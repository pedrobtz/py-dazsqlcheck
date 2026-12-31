"""What is known about the rows of a relation, and how each operation changes it.

A function here takes what is known of its inputs and returns what is known of its result. It
holds for all data that keeps to the contract; what is not certain is left out. Columns are any
hashable values, and those of two inputs of a join have to differ.

A column may also stand for a whole row: `number` it, and it has a value of its own in each. After
a join it tells whether that row is there more than once.
"""

from collections.abc import Hashable, Iterable, Mapping
from dataclasses import dataclass, replace
from itertools import product

Column = Hashable
MOST_KEYS = 32  # joins of joins multiply them, and leaving one out is safe


@dataclass(frozen=True)
class Key:
    """Columns on which no two rows agree.

    If it is strict, NULL counts as equal to NULL. If not, rows with a NULL in it may repeat.
    """

    columns: frozenset[Column]
    strict: bool


@dataclass(frozen=True)
class Facts:
    """What holds for the rows of a relation.

    ``equal`` holds sets of columns that have the same value in each row, or are all NULL.
    ``constant`` columns have one value in all rows, which is not NULL.
    """

    keys: frozenset[Key] = frozenset()
    required: frozenset[Column] = frozenset()
    equal: frozenset[frozenset[Column]] = frozenset()
    constant: frozenset[Column] = frozenset()

    def same(self, column: Column) -> frozenset[Column]:
        """The columns equal to this one, itself included."""
        return next((group for group in self.equal if column in group), frozenset([column]))

    def unique(self, columns: Iterable[Column], nulls: Iterable[Column] = ()) -> bool:
        """Whether at most one row has given values in these columns.

        The values are not NULL, except in ``nulls``, where NULL is looked for as well.
        """
        columns, nulls = set(columns), set(nulls)
        valued = self.constant.union(*(self.same(c) for c in columns - nulls))
        given = valued.union(*(self.same(c) for c in nulls))
        return any(
            key.columns <= given and (key.strict or key.columns <= valued | self.required)
            for key in self.keys
        )


NOTHING = Facts()


def _facts(
    keys: Iterable[Key],
    required: Iterable[Column] = (),
    equal: Iterable[Iterable[Column]] = (),
    constant: Iterable[Column] = (),
) -> Facts:
    """Facts with what follows from them filled in, and no key that says less than another."""
    groups: list[frozenset[Column]] = []
    for columns in equal:
        joined = frozenset(columns)
        apart = []
        for group in groups:
            if group & joined:
                joined |= group
            else:
                apart.append(group)
        groups = [*apart, joined]
    groups = [group for group in groups if len(group) > 1]
    fixed, filled = set(constant), {*required, *constant}
    for group in groups:
        if group & fixed:
            fixed |= group
        if group & filled:
            filled |= group
    kept: list[Key] = []
    known = {Key(k.columns, k.strict or k.columns <= filled) for k in keys}
    for key in sorted(
        known, key=lambda k: (len(k.columns), not k.strict, sorted(map(str, k.columns)))
    ):
        if not any(k.columns <= key.columns and k.strict >= key.strict for k in kept):
            kept.append(key)
    return Facts(
        frozenset(kept[:MOST_KEYS]), frozenset(filled), frozenset(groups), frozenset(fixed)
    )


def scan(keys: Iterable[Key], required: Iterable[Column]) -> Facts:
    """A stored table."""
    return _facts(keys, required)


def where(
    facts: Facts,
    *,
    constant: Iterable[Column] = (),
    equal: Iterable[tuple[Column, Column]] = (),
    required: Iterable[Column] = (),
) -> Facts:
    """The rows in which some columns have a given value, or are equal, or are not NULL."""
    equal = list(equal)
    return _facts(
        facts.keys,
        facts.required.union(required, *equal),
        [*facts.equal, *equal],
        facts.constant.union(constant),
    )


def select(
    facts: Facts, columns: Mapping[Column, Column | None], constant: Iterable[Column] = ()
) -> Facts:
    """Other columns: each new one with the old one it repeats, or None if it is computed."""
    made: dict[Column, set[Column]] = {}
    for new, old in columns.items():
        if old is not None:
            for column in facts.same(old):
                made.setdefault(column, set()).add(new)
    keys = []
    for key in facts.keys:
        needed = key.columns - facts.constant
        if all(column in made for column in needed):
            keys.append(Key(frozenset(min(made[c], key=str) for c in needed), key.strict))
    return _facts(
        keys,
        (new for column in facts.required for new in made.get(column, ())),
        made.values(),
        [*constant, *(new for column in facts.constant for new in made.get(column, ()))],
    )


@dataclass(frozen=True)
class Pair:
    """A column of the left and one of the right that a join sets equal.

    None is something computed from that side, which has one value for each of its rows.
    ``nulls`` is for ``<=>``, where NULL meets NULL.
    """

    left: Column | None
    right: Column | None
    nulls: bool = False


def meets_one(facts: Facts, columns: Mapping[Column, bool]) -> bool:
    """Whether a row of the other side meets at most one row here.

    ``columns`` are those the join compares, with True for each compared by ``<=>``.
    """
    return facts.unique(columns, [column for column, nulls in columns.items() if nulls])


def meet_once(left: Facts, right: Facts, pairs: Iterable[Pair]) -> tuple[bool, bool]:
    """Whether each row of the right meets at most one of the left, and the other way round."""
    pairs = list(pairs)
    return (
        meets_one(left, {p.left: p.nulls for p in pairs if p.left is not None}),
        meets_one(right, {p.right: p.nulls for p in pairs if p.right is not None}),
    )


def join(kind: str, left: Facts, right: Facts, pairs: Iterable[Pair] = ()) -> Facts:
    """A join: inner, left, right, full, semi or anti. Without pairs, each row meets every row."""
    pairs = list(pairs)
    if kind == "right":
        return join("left", right, left, [Pair(p.right, p.left, p.nulls) for p in pairs])
    if kind == "anti":
        return left
    if kind == "semi":
        return where(left, required=[p.left for p in pairs if not p.nulls and p.left is not None])
    left_once, right_once = meet_once(left, right, pairs)
    both = [
        Key(a.columns | b.columns, a.strict and b.strict) for a, b in product(left.keys, right.keys)
    ]
    equal = [*left.equal, *right.equal]
    # In an outer join, rows without a partner are NULL in every column of the other side.
    if kind == "inner":
        keys = both + [*left.keys] * right_once + [*right.keys] * left_once
        both_sides = [
            (p.left, p.right) for p in pairs if p.left is not None and p.right is not None
        ]
        matched = [column for p in pairs if not p.nulls for column in (p.left, p.right)]
        return _facts(
            keys,
            left.required.union(right.required, (c for c in matched if c is not None)),
            [*equal, *both_sides],
            left.constant | right.constant,
        )
    lax_left = [Key(key.columns, False) for key in left.keys if key.columns]
    lax_right = [Key(key.columns, False) for key in right.keys if key.columns]
    if kind == "left":
        keys = both + [*left.keys] * right_once + lax_right * left_once
        return _facts(keys, left.required, equal, left.constant)
    if kind == "full":
        # A left and a right row, each alone, agree on a key that is NULL in both.
        filled = left.required | right.required
        both = [Key(k.columns, k.strict and bool(k.columns & filled)) for k in both if k.columns]
        return _facts(both + lax_left * right_once + lax_right * left_once, (), equal)
    raise ValueError(kind)


def group(facts: Facts, by: Iterable[Column]) -> Facts:
    """One row for each value of some columns, and one row if there are none."""
    by = frozenset(by)
    keys = [Key(by, True), *(key for key in facts.keys if key.columns <= by)]
    return _facts(
        keys, facts.required & by, (group & by for group in facts.equal), facts.constant & by
    )


def distinct(facts: Facts, columns: Iterable[Column]) -> Facts:
    """No row twice. ``columns`` are all there are."""
    return _facts(
        [*facts.keys, Key(frozenset(columns), True)], facts.required, facts.equal, facts.constant
    )


def number(facts: Facts, by: Iterable[Column], column: Column) -> Facts:
    """A new column that numbers the rows of each partition from 1: ``row_number()``."""
    keys = [*facts.keys, Key(frozenset(by) | {column}, True)]
    return _facts(keys, [*facts.required, column], facts.equal, facts.constant)


def first(facts: Facts) -> Facts:
    """At most one row: ``LIMIT 1``."""
    return _facts([Key(frozenset(), True)], facts.required, facts.equal, facts.constant)


def repeated(facts: Facts) -> Facts:
    """Any number of rows for each one, as ``explode`` makes."""
    return replace(facts, keys=frozenset())
