"""The rules for keys, against rows.

A random plan runs twice: through the rules, and on lists of rows by the plain functions here.
Whatever the rules claim has to hold for the rows. Each rule also has a wrong version, which the
same comparison has to refute.
"""

import random
from itertools import count, product
from pathlib import Path

import pytest

import dazsqlcheck.keys
from dazsqlcheck.keys import NOTHING, Facts, Key, Pair

SOURCE = Path(dazsqlcheck.keys.__file__).read_text(encoding="utf-8")
VALUES = (None, None, 1, 2)
KINDS = ("inner", "left", "right", "full", "semi", "anti")
PLANS = 30_000


# What the operations do to rows. A row maps each column to a value.


def equal(a, b, nulls=False):
    return a == b if nulls else a is not None and a == b


def side(row, column):
    """What a join compares: a column, or something computed from the row."""
    return row[column] if column is not None else sum(value or 0 for value in row.values()) % 3


def join_rows(kind, left, right, names, pairs):
    def met(a, b):
        return all(equal(side(a, p.left), side(b, p.right), p.nulls) for p in pairs)

    if kind in ("semi", "anti"):
        return [a for a in left if any(met(a, b) for b in right) == (kind == "semi")]
    rows = [{**a, **b} for a in left for b in right if met(a, b)]
    if kind in ("left", "full"):
        rows += [
            {**a, **dict.fromkeys(names[1])} for a in left if not any(met(a, b) for b in right)
        ]
    if kind in ("right", "full"):
        rows += [
            {**dict.fromkeys(names[0]), **b} for b in right if not any(met(a, b) for a in left)
        ]
    return rows


def numbered(rows, by, column):
    seen, result = {}, []
    for row in rows:
        value = tuple(row[c] for c in by)
        seen[value] = seen.get(value, 0) + 1
        result.append({**row, column: seen[value]})
    return result


def different(rows):
    return [row for i, row in enumerate(rows) if row not in rows[:i]]


# Whether facts hold


def refuted(facts, rows):
    """The first fact that the rows break, if any."""
    for key in facts.keys:
        seen = set()
        for row in rows:
            value = tuple(row[c] for c in sorted(key.columns))
            if None in value and not key.strict:
                continue
            if value in seen:
                return key
            seen.add(value)
    for column in facts.required:
        if any(row[column] is None for row in rows):
            return f"{column} is NULL"
    for group in facts.equal:
        if any(len({row[c] for c in group}) > 1 for row in rows):
            return f"{group} differ"
    for column in facts.constant:
        if len({row[column] for row in rows} | {None}) > 2 or any(r[column] is None for r in rows):
            return f"{column} is not constant"
    return None


# Random plans


class Plan:
    """A relation that is made step by step, as facts and as rows."""

    def __init__(self, rules, choose):
        self.rules, self.choose, self.names, self.steps = rules, choose, count(), []

    def name(self):
        return f"c{next(self.names):02}"

    def some(self, columns, least=0, most=3):
        columns = sorted(columns)
        number = self.choose.randint(min(least, len(columns)), min(most, len(columns)))
        return self.choose.sample(columns, number)

    def table(self):
        columns = [self.name() for _ in range(self.choose.randint(1, 3))]
        required = self.some(columns)
        keys = [
            Key(frozenset(key), set(key) <= set(required) or self.choose.random() < 0.3)
            for key in (self.some(columns, 1, 2) for _ in range(self.choose.randint(0, 2)))
        ]
        rows = []
        for _ in range(self.choose.randint(0, 6)):
            row = {c: self.choose.choice(VALUES[2:] if c in required else VALUES) for c in columns}
            if refuted(Facts(frozenset(keys)), [*rows, row]) is None:
                rows.append(row)
        self.steps.append(f"table {columns} {keys} required {required}")
        return self.rules.scan(keys, required), columns, rows

    def relation(self, depth):
        if depth == 0:
            return self.table()
        step = self.choose.choice(
            ["where", "select", "join", "join", "group", "distinct", "number", "first", "repeated"]
        )
        facts, columns, rows = self.relation(depth - 1)
        result = getattr(self, step)(facts, columns, rows)
        if step != "join":
            self.steps.append(f"{step} -> {result[1]}")
        return result

    def where(self, facts, columns, rows):
        how = self.choose.choice(["constant", "equal", "required"])
        chosen = self.some(columns, 1, 2)
        if how == "constant":
            rows = [row for row in rows if all(row[c] == 1 for c in chosen)]
            facts = self.rules.where(facts, constant=chosen)
        elif how == "equal":
            a, b = chosen[0], chosen[-1]
            rows = [row for row in rows if equal(row[a], row[b])]
            facts = self.rules.where(facts, equal=[(a, b)])
        else:
            rows = [row for row in rows if all(row[c] is not None for c in chosen)]
            facts = self.rules.where(facts, required=chosen)
        self.steps.append(f"{how} {chosen}")
        return facts, columns, rows

    def select(self, facts, columns, rows):
        made = {self.name(): c for c in self.some(columns, 1) + self.some(columns, 0, 1)}
        computed, constant = self.name(), self.name()
        self.steps.append(f"{made} {computed} computed {constant} constant")
        rows = [
            {**{new: row[old] for new, old in made.items()}, computed: i % 2 or None, constant: 1}
            for i, row in enumerate(rows)
        ]
        facts = self.rules.select(facts, {**made, computed: None, constant: None}, [constant])
        return facts, [*made, computed, constant], rows

    def join(self, facts, columns, rows):
        other, more, others = self.relation(self.choose.randint(0, 1))
        kind = self.choose.choice(KINDS)
        pairs = [
            Pair(
                self.choose.choice([*columns, None]),
                self.choose.choice([*more, None]),
                self.choose.random() < 0.3,
            )
            for _ in range(self.choose.choice([0, 1, 1, 1, 2]))
        ]
        self.steps.append(f"{kind} join on {pairs}")
        found = self.rules.join(kind, facts, other, pairs)
        rows = join_rows(kind, rows, others, (columns, more), pairs)
        return found, columns if kind in ("semi", "anti") else [*columns, *more], rows

    def group(self, facts, columns, rows):
        by, total = self.some(columns), self.name()
        groups = different([{c: row[c] for c in by} for row in rows]) if by else [{}]
        rows = [{**row, total: self.choose.choice(VALUES)} for row in groups]
        return self.rules.group(facts, by), [*by, total], rows

    def distinct(self, facts, columns, rows):
        return self.rules.distinct(facts, columns), columns, different(rows)

    def number(self, facts, columns, rows):
        by, column = self.some(columns), self.name()
        self.steps.append(f"by {by}")
        return (
            self.rules.number(facts, by, column),
            [*columns, column],
            numbered(rows, by, column),
        )

    def first(self, facts, columns, rows):
        return self.rules.first(facts), columns, rows[:1]

    def repeated(self, facts, columns, rows):
        rows = [row for row in rows for _ in range(self.choose.randint(0, 2))]
        return self.rules.repeated(facts), columns, rows


def counterexample(rules, plans=PLANS):
    """A plan whose rows break what the rules claim of it, or None."""
    for seed in range(plans):
        plan = Plan(rules, random.Random(seed))
        facts, _, rows = plan.relation(plan.choose.randint(1, 4))
        if (broken := refuted(facts, rows)) is not None:
            return "\n".join([f"plan {seed}", *plan.steps, f"broken: {broken}", *map(str, rows)])
    return None


def test_what_the_rules_claim_holds():
    assert (found := counterexample(dazsqlcheck.keys)) is None, found


# A right rule, and a wrong one in its place
WRONG = {
    "a lax key found by NULL": ("(key.strict or key.columns <= valued | self.required)", "True"),
    "a column that may be NULL counts": ("columns - nulls)", "columns)"),
    "a lax key is strict": ("k.strict or k.columns <= filled", "True"),
    "strict, with one column filled": (
        "k.strict or k.columns <= filled",
        "k.strict or bool(k.columns & filled)",
    ),
    "a new column keeps a key": (
        "if all(column in made for column in needed):",
        "needed = {c for c in needed if c in made}\n        if needed:",
    ),
    "a key goes with NULLs in the constants": ("needed = key.columns - facts.constant", "needed = key.columns - facts.constant - facts.required"),
    "semi join, <=> rejects NULL": ("for p in pairs if not p.nulls and p.left", "for p in pairs if p.left"),
    "inner join, <=> rejects NULL": ("for p in pairs if not p.nulls for column", "for p in pairs for column"),
    "inner join, left keys always": ("[*left.keys] * right_once + [*right.keys]", "[*left.keys] + [*right.keys]"),
    "inner join, right keys always": ("[*right.keys] * left_once\n        both_sides", "[*right.keys]\n        both_sides"),
    "inner join, the sides swapped": ("[*left.keys] * right_once + [*right.keys] * left_once", "[*left.keys] * left_once + [*right.keys] * right_once"),
    "a computed side finds a row": ("{p.right: p.nulls for p in pairs if p.right is not None}", "{p.right or min(right.required, default=None): p.nulls for p in pairs}"),
    "a union of keys is strict": ("a.strict and b.strict", "a.strict or b.strict"),
    "a union of keys needs one side": ("Key(a.columns | b.columns,", "Key(a.columns,"),
    "left join, left keys always": ("both + [*left.keys] * right_once + lax_right", "both + [*left.keys] + lax_right"),
    "left join, right keys stay strict": ("lax_right = [Key(key.columns, False)", "lax_right = [Key(key.columns, key.strict)"),
    "left join, right keys always": ("lax_right * left_once\n        return _facts(keys, left.required", "lax_right\n        return _facts(keys, left.required"),
    "left join, an empty key of the right": ("for key in right.keys if key.columns]", "for key in right.keys]"),
    "left join, right columns filled": ("_facts(keys, left.required, equal", "_facts(keys, left.required | right.required, equal"),
    "left join, right constants": ("equal, left.constant)", "equal, left.constant | right.constant)"),
    "left join, columns compared are equal": ("return _facts(keys, left.required, equal,", "return _facts(keys, left.required, [*equal, *((p.left, p.right) for p in pairs if None not in (p.left, p.right))],"),
    "full join, a key of NULLs": ("k.strict and bool(k.columns & filled)", "k.strict"),
    "full join, left keys stay strict": ("lax_left = [Key(key.columns, False)", "lax_left = [Key(key.columns, key.strict)"),
    "full join, left keys always": ("lax_left * right_once", "lax_left"),
    "full join, right keys always": ("lax_right * left_once, (), equal)", "lax_right, (), equal)"),
    "full join, an empty key": ("for k in both if k.columns]", "for k in both]"),
    "full join, columns filled": ("lax_right * left_once, (), equal)", "lax_right * left_once, left.required, equal)"),
    "group, a key that is not grouped by": ("key for key in facts.keys if key.columns <= by", "Key(key.columns & by, key.strict) for key in facts.keys"),
    "group, by fewer columns": ("[Key(by, True), *", "[Key(frozenset(sorted(by)[:1]), True), *"),
    "number, a key without the number": ("frozenset(by) | {column}", "frozenset(by)"),
    "number, a key without the partition": ("frozenset(by) | {column}", "frozenset({column})"),
    "repeated rows keep their keys": ("replace(facts, keys=frozenset())", "facts"),
}  # fmt: skip


@pytest.mark.parametrize("name", WRONG)
def test_a_wrong_rule_is_refuted(name):
    right, wrong = WRONG[name]
    assert SOURCE.count(right) == 1, right
    rules = type(dazsqlcheck.keys)("wrong")
    exec(compile(SOURCE.replace(right, wrong), "wrong", "exec"), vars(rules))
    assert counterexample(rules) is not None


# Being silent is safe and useless: what has to be found


def test_a_foreign_key_join_keeps_the_keys_of_its_many_side():
    orders = dazsqlcheck.keys.scan([Key(frozenset(["o"]), True)], ["o"])
    customers = dazsqlcheck.keys.scan([Key(frozenset(["c"]), True)], ["c"])
    for kind, both in product(("inner", "left"), (False, True)):
        facts = dazsqlcheck.keys.join(kind, orders, customers, [Pair("fk", "c", both)])
        assert facts.unique(["o"]) and not facts.unique(["c"]), kind


def test_the_first_row_of_each_partition_is_a_key():
    facts = dazsqlcheck.keys.number(NOTHING, ["c"], "n")
    assert not facts.unique(["c"])
    assert dazsqlcheck.keys.where(facts, constant=["n"]).unique(["c"], ["c"])


def test_a_key_is_followed_through_equal_and_constant_columns():
    facts = dazsqlcheck.keys.scan([Key(frozenset(["a", "b"]), True)], [])
    facts = dazsqlcheck.keys.where(facts, constant=["a"], equal=[("b", "c")])
    assert dazsqlcheck.keys.select(facts, {"x": "c"}).unique(["x"])


def test_a_lax_key_does_for_equality_only():
    facts = dazsqlcheck.keys.scan([Key(frozenset(["a"]), False)], [])
    assert facts.unique(["a"]) and not facts.unique(["a"], ["a"])
    assert dazsqlcheck.keys.where(facts, required=["a"]).unique(["a"], ["a"])


def test_a_lax_key_does_not_displace_a_strict_one():
    keys = [Key(frozenset(["a"]), False), Key(frozenset(["a", "b"]), True)]
    assert dazsqlcheck.keys.scan(keys, []).unique(["a", "b"], ["a", "b"])


def test_the_number_of_keys_stays_small():
    facts = NOTHING
    for i in range(8):
        keys = [Key(frozenset([f"{i}{side}"]), True) for side in "ab"]
        table = dazsqlcheck.keys.scan(keys, [])
        facts = dazsqlcheck.keys.join("inner", facts, table) if i else table
    assert 0 < len(facts.keys) <= dazsqlcheck.keys.MOST_KEYS
