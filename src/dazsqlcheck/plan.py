"""Read a query plan: where each column comes from, what each join compares, and which columns
identify a row.

A plan is a SQLGlot query in which every step so far is a CTE. Each step is read once, when it
is new, against the columns of the steps before it.

To tell whether a sum counts something twice, each row of a table, group or union has a hidden
column that names it, a `Row`. Each column of a step knows from which rows its value comes. A sum
counts each value once if no two of the rows it adds up come from the same rows.
"""

import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from typing import Protocol

from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.schema import MappingSchema

from dazsqlcheck import keys
from dazsqlcheck.keys import NOTHING, Facts, Key, Pair
from dazsqlcheck.model import Relationship
from dazsqlcheck.results import common, result_type
from dazsqlcheck.types import normalise

_NAMED = re.compile(r"(?:Unknown column: |Column )[`'\"]*(?P<name>[^`'\"]+?)[`'\"]*(?:$| |\.)")
_JOIN = "dazsqlcheck_join"
_INTEGERS = ("tinyint", "smallint", "int", "bigint")
_TEXT = ("string", "varchar")
_GENERATORS = ("stack", "inline", "inline_outer", "variant_explode", "variant_explode_outer")
_REJECT_NULL = (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Like)
SUBTOTALS = "dazsqlcheck_subtotals"  # marks a GROUP BY that stands for a rollup or a cube
_NEW = "dazsqlcheck_new"  # numbers the columns in WHERE that the same SELECT may have named
PIVOT = "dazsqlcheck_pivot"  # names, on a GROUP BY, the column whose values it also groups by
_COUNTED = "dazsqlcheck_counted"  # marks an aggregate that was looked at
_FIXED = ("tinyint", "smallint", "int", "date")  # Spark compares them with any type, value by value
# Aggregates that give the same if a row is there twice.
_SAFE = (
    exp.Max, exp.Min, exp.First, exp.Last, exp.AnyValue, exp.ArgMax, exp.ArgMin, exp.ApproxDistinct,
    exp.ArrayUniqueAgg, exp.BitwiseAndAgg, exp.BitwiseOrAgg, exp.LogicalAnd, exp.LogicalOr,
    exp.Grouping, exp.GroupingId,
)  # fmt: skip
_SAFE_NAMES = ("some", "any", "every", "bool_and", "bool_or", "grouping_id")
# Functions of a window that say where a row is, or give the value of another.
_PLACES = (
    exp.RowNumber, exp.Rank, exp.DenseRank, exp.PercentRank, exp.CumeDist, exp.Ntile, exp.Lag,
    exp.Lead, exp.FirstValue, exp.LastValue, exp.NthValue,
)  # fmt: skip
_PLACE_NAMES = ("row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag",
                "lead", "first_value", "last_value", "nth_value")  # fmt: skip
_CALLS = (exp.AggFunc, exp.Anonymous, exp.WithinGroup)
# These are never NULL, whatever they are given.
_VALUED = (
    exp.Count, exp.CountIf, exp.ApproxDistinct, exp.ArrayAgg, exp.ArrayUniqueAgg, exp.Rank,
    exp.DenseRank, exp.Is, exp.NullSafeEQ, exp.CurrentDate, exp.CurrentTimestamp, exp.Struct,
)  # fmt: skip
_BY_CHANCE = (exp.Rand, exp.Randn, exp.Uuid)


class Unreadable(Exception):
    """The plan holds something that this module does not understand."""


class Unresolved(Exception):
    """A column reference that no input has, or that more than one has."""

    def __init__(self, name: str, candidates: list[str], ambiguous: bool) -> None:
        super().__init__(name)
        self.name, self.candidates, self.ambiguous = name, candidates, ambiguous


@dataclass(frozen=True)
class Origin:
    """The contract column whose values a column of the plan holds, unchanged.

    ``instance`` is the way from here to one reading of the table. A table that is read twice
    has two, and columns of the two do not describe the same row.
    """

    table: str
    column: str
    instance: tuple[str, ...] = ()

    def __str__(self) -> str:
        return f"{self.table}.{self.column}"


@dataclass(frozen=True)
class Row:
    """A hidden column that names a row of a table, of a group or of a union.

    ``path`` is the way from here to it, and ``label`` what the user calls such a row.
    """

    path: tuple[str, ...]
    label: str

    def __str__(self) -> str:
        return ".".join(self.path)


Rows = frozenset[Row]
NO_ROWS: Rows = frozenset()


@dataclass(frozen=True)
class Cause:
    """What put a row in several rows: a join, by its number, with other rows; or a list."""

    join: int | None
    label: str


@dataclass(frozen=True)
class Output:
    """A column of a step. ``type`` is None when it is not known for certain."""

    name: str
    origin: Origin | None = None
    type: str | None = None
    rows: Rows = NO_ROWS  # those its value comes from
    missing: int | None = None  # the outer join that leaves it NULL in rows without a partner


class Relation(tuple[Output, ...]):
    """The columns of a step, and what is known of its rows, by the columns' names."""

    facts: Facts
    repeated: Mapping[Row, Cause]

    def __new__(
        cls,
        outputs: Iterable[Output] = (),
        facts: Facts = NOTHING,
        repeated: Mapping[Row, Cause] | None = None,
    ) -> "Relation":
        made = super().__new__(cls, outputs)
        made.facts = facts
        made.repeated = repeated or {}
        return made


def new_rows(outputs: Iterable[Output], facts: Facts, label: str) -> Relation:
    """A relation whose rows are those of no other: a table, or one that DISTINCT made."""
    row = Row((), label)
    return Relation(
        (replace(output, rows=frozenset([row]), missing=None) for output in outputs),
        keys.number(facts, [], row),
    )


@dataclass(frozen=True)
class Equality:
    """Two columns that a join sets equal, as origins and as they are written."""

    left: Origin | None
    right: Origin | None
    names: tuple[str, str]
    nullable: tuple[bool, bool] = (True, True)  # whether each may be NULL before the join
    types: tuple[str | None, str | None] = (None, None)


@dataclass(frozen=True)
class Join:
    """A join, by the equalities between the joined input and those before it."""

    number: int
    kind: str
    equalities: tuple[Equality, ...]
    has_condition: bool
    # Whether a row of the other side meets at most one row of the left, and of the right.
    left_once: bool
    right_once: bool
    # Columns that the join sets equal to themselves, if one side has one row per value of them.
    # Such a join repeats no row of the other side.
    one_per: tuple[Origin, ...] = ()
    single: bool = False  # one side has at most one row


@dataclass(frozen=True)
class Repeat:
    """An aggregate that may count a value more than once."""

    call: str
    reads: tuple[str, ...]
    row: Row
    cause: Cause | None


class Watcher(Protocol):
    """Who is told what is found in a plan. Each thing is told once."""

    def joined(self, join: Join) -> None: ...

    def counted_twice(self, repeat: Repeat) -> None: ...

    def undone(self, join: int, column: str) -> None: ...

    def opaque_field(self, what: str) -> None: ...


class Plans:
    """The plans of one traced function."""

    def __init__(self, watcher: Watcher) -> None:
        self.sources: dict[str, Relation] = {}  # stored tables and views
        self.watcher = watcher
        self._known: dict[int, tuple[exp.Expression, Relation]] = {}
        self._joins = 0
        self._undone: set[int] = set()

    def read(self, query: exp.Expression, *, record: bool = True) -> Relation:
        """Return the columns of a query, and report each join not seen before."""
        return self._query(query, self.sources, record)

    def inputs(self, query: exp.Expression) -> dict[str, list[str]]:
        """The columns of each input of the last step, by the input's name."""
        steps = dict(self._steps(query, self.sources, False))
        tables = [
            part.this
            for part in (query.args.get("from_"), *(query.args.get("joins") or []))
            if part is not None and isinstance(part.this, exp.Table)
        ]
        return {t.alias_or_name: [o.name for o in steps.get(t.name, ())] for t in tables}

    def _query(
        self, query: exp.Expression, known: Mapping[str, Relation], record: bool
    ) -> Relation:
        return self._body(query, self._steps(query, known, record), record)

    def _steps(
        self, query: exp.Expression, known: Mapping[str, Relation], record: bool
    ) -> Mapping[str, Relation]:
        steps = query.args.get("with_")
        if steps is None:
            return known
        if steps.args.get("recursive"):
            raise Unreadable("a recursive WITH is not supported")
        known = dict(known)
        for step in steps.expressions:
            kept = self._known.get(id(step.this)) if record else None
            relation = kept[1] if kept else self._query(step.this, known, record)
            if record:
                # Holding the node keeps its id from being used again.
                self._known[id(step.this)] = step.this, relation
            if renamed := step.args["alias"].args.get("columns"):
                names = {o.name: new.name for o, new in zip(relation, renamed, strict=True)}
                kept_rows = {row: row for output in relation for row in output.rows}
                relation = Relation(
                    (replace(output, name=names[output.name]) for output in relation),
                    keys.select(relation.facts, {names[n]: n for n in names} | kept_rows),
                    relation.repeated,
                )
            known[step.alias] = relation
        return known

    def _body(self, query: exp.Expression, known: Mapping[str, Relation], record: bool) -> Relation:
        if record:
            for join in query.find_all(exp.Join):
                # `meta` survives the copies that SQLFrame makes of a step.
                join.meta.setdefault(_JOIN, self._new_join())
        steps = query.args.pop("with_", None)
        try:
            body = query.copy()
        finally:
            if steps is not None:
                query.args["with_"] = steps
        _free_lambda_variables(body)
        used = _Known({t.name: known[t.name] for t in body.find_all(exp.Table) if t.name in known})
        body = _qualify(body, used)
        scopes = traverse_scope(body)
        if record:
            for scope in scopes:
                _selected(scope, used, self)
        for scope in scopes:
            for value in scope.find_all(exp.Dot, exp.Bracket):
                known_type = _type_of(value, scope, used)
                if record and known_type is None and isinstance(value, exp.Dot):
                    self.watcher.opaque_field(
                        f"field {_field(value)} of a value whose type is not known"
                    )
        if record:
            for join in query.find_all(exp.Join):
                join.meta[_JOIN] = -abs(join.meta.get(_JOIN, 1))  # seen
            for call in query.find_all(*_CALLS):
                call.meta[_COUNTED] = True
        return _outputs(scopes[-1], used)

    def _new_join(self) -> int:
        self._joins += 1
        return self._joins

    def see(self, joined: "_Joined") -> None:
        """Tell of a join, unless it was told before."""
        join, rows = joined.join, joined.rows
        if join.meta.get(_JOIN, 0) < 0:
            return
        name = join.this.alias_or_name
        found = []
        for _, sides in _equalities(joined.parts, name):
            left, right = map(rows.output, sides)
            nullable = tuple(
                _value(side) not in facts.required
                for side, facts in zip(sides, (joined.left, joined.right), strict=True)
            )
            names = _name(sides[0]), _name(sides[1])
            types = left.type, right.type
            found.append(Equality(left.origin, right.origin, names, nullable, types))
        self.watcher.joined(
            Join(
                join.meta[_JOIN],
                joined.kind,
                tuple(found),
                bool(joined.parts),
                *keys.meet_once(joined.left, joined.right, joined.pairs),
                _one_per(joined),
                any(facts.unique([]) for facts in (joined.left, joined.right)),
            )
        )

    def count(self, call: exp.Expression, rows: "_Rows", by: list[object]) -> None:
        """Tell of an aggregate that may count a value twice among rows with one value in ``by``."""
        if call.meta.get(_COUNTED):
            return
        read = frozenset[Row]().union(*(rows.behind(v) for v in call.iter_expressions()))
        if not read or rows.once(read, by):
            return
        named = [c for c in call.find_all(exp.Column) if rows.behind(c)]
        found = [(rows.columns.get(_value(c)), c.name) for c in named]
        columns = dict.fromkeys(str(o.origin) if o and o.origin else name for o, name in found)
        ordered = sorted(read, key=str)
        row = next((r for r in ordered if r in rows.repeated), ordered[0])
        self.watcher.counted_twice(Repeat(_name(call), tuple(columns), row, rows.repeated.get(row)))

    def undo(self, join: int, column: str) -> None:
        """Tell of an outer join whose rows without a partner are left out again."""
        if join not in self._undone:
            self._undone.add(join)
            self.watcher.undone(join, column)


class _Known(dict[str, Relation]):
    """The steps that a query uses, and what was read of its subqueries, each by its id."""

    def __init__(self, steps: Mapping[str, Relation]) -> None:
        super().__init__(steps)
        self.subqueries: dict[int, Relation] = {}


@dataclass
class _Rows:
    """What is known of the rows inside one SELECT, as its parts are read one after the other.

    A column is a pair of its input and its name here, and any other expression stands for itself.
    """

    scope: Scope
    known: _Known
    watch: Plans | None = None
    facts: Facts = NOTHING
    columns: dict[object, Output] = field(default_factory=dict)
    repeated: dict[Row, Cause] = field(default_factory=dict)
    inputs: dict[str, Row] = field(default_factory=dict)  # for inputs whose columns are not known
    totals: dict[Row, object] = field(default_factory=dict)  # stands for the value of a partition
    lists: dict[int, Row] = field(default_factory=dict)  # what an `explode` makes, by its id
    group: Row | None = None  # set once the rows are groups

    def output(self, value: exp.Expression) -> Output:
        return _output(value, self.scope, self.known)

    def conditions(self, parts: Iterable[exp.Expression]) -> dict[str, list[object]]:
        return _conditions(parts, self.scope, self.known)

    def add(self, name: str) -> Facts:
        """Take in the columns of an input, and return what is known of its rows."""
        relation = _source(name, self.scope, self.known)
        mapping: dict[object, object] = {}
        for output in relation:
            here = frozenset(_under(name, row) for row in output.rows)
            self.columns[name, output.name] = replace(output, rows=here)
            mapping[name, output.name] = output.name
            mapping.update((_under(name, row), row) for row in output.rows)
        self.repeated.update((_under(name, row), why) for row, why in relation.repeated.items())
        facts = keys.select(relation.facts, mapping)
        if not relation:
            self.inputs[name] = Row((name,), "input")
            facts = keys.number(facts, [], self.inputs[name])
        return facts

    def rows(self) -> Rows:
        """All rows that a row here is made of."""
        if self.group:
            return frozenset([self.group, *self.lists.values()])
        known = NO_ROWS.union(*(output.rows for output in self.columns.values()))
        return known | set(self.inputs.values()) | set(self.lists.values())

    def behind(self, value: exp.Expression) -> Rows:
        """The rows that a value comes from: with the same rows, it is the same value."""
        if isinstance(value, exp.Window):
            if value.args.get("order"):
                return self.rows()
            by = value.args.get("partition_by") or []
            made = {Row(("total", v.sql()), "partition"): _value(v) for v in by}
            made = made or {Row(("total",), "whole"): None}
            self.totals |= made
            return frozenset(made)
        if id(value) in self.lists:
            return frozenset([self.lists[id(value)]])
        if self.group and isinstance(value, exp.Column | exp.AggFunc):
            return frozenset([self.group])
        if isinstance(value, exp.Column):
            found = self.columns.get(_value(value))
            row = self.inputs.get(value.table)
            return found.rows if found else frozenset([row]) if row else NO_ROWS
        if isinstance(value, _BY_CHANCE):
            return self.rows()
        return NO_ROWS.union(*(self.behind(part) for part in value.iter_expressions()))

    def once(self, read: Rows, by: Iterable[object] = ()) -> bool:
        """Whether no two rows with one value in ``by`` come from the same of these rows."""
        return once(self.columns, self.facts, read, by)

    def spread(self, before: Facts, cause: Cause) -> None:
        """Note the rows that were there once and are not any more."""
        for row in self.rows():
            if row not in self.repeated and before.unique([row]) and not self.facts.unique([row]):
                self.repeated[row] = cause

    def explode(self, value: exp.Expression, name: str) -> Row:
        """Several rows for each one, by a function that gives a list."""
        made, read, before = Row((name,), "element"), self.behind(value), self.facts
        once = not read or self.once(read)
        cause = next((self.repeated[row] for row in read if row in self.repeated), None)
        self.facts = keys.repeated(self.facts)
        if once:
            self.facts = keys.number(self.facts, [], made)
        elif cause:
            self.repeated[made] = cause
        self.spread(before, Cause(None, "element of a list"))
        return made

    def where(self, parts: Iterable[exp.Expression]) -> None:
        said = self.conditions(parts)
        self.facts = keys.where(self.facts, **said)
        self.need(said["required"] + said["constant"])

    def need(self, columns: Iterable[object]) -> None:
        """These columns are not NULL from here, which may undo an outer join."""
        for column in columns:
            found = self.columns.get(column)
            if self.watch and found and found.missing is not None:
                self.watch.undo(found.missing, str(found.origin or found.name))


def once(
    columns: Mapping[object, Output], facts: Facts, read: Rows, by: Iterable[object] = ()
) -> bool:
    """Whether no two rows with one value in ``by`` come from the same of these rows."""
    by = set(by) - {None}
    # What comes from these rows alone has one value too, which may be NULL.
    fixed = {column for column, output in columns.items() if output.rows and output.rows <= read}
    return facts.unique({*read, *by, *fixed}, by | fixed)


def _under(name: str, row: Row) -> Row:
    return replace(row, path=(name, *row.path))


@dataclass(frozen=True)
class _Joined:
    """A join, with what is known of the rows on each side of it."""

    join: exp.Join
    kind: str
    rows: _Rows
    parts: list[exp.Expression]  # the conditions that all have to hold
    pairs: list[Pair]
    left: Facts
    right: Facts


def _equalities(
    parts: Iterable[exp.Expression], name: str
) -> Iterator[tuple[exp.Expression, tuple[exp.Expression, exp.Expression]]]:
    """The conditions that set something of an earlier input equal to something of this one."""
    for part in parts:
        if not isinstance(part, exp.EQ | exp.NullSafeEQ):
            continue
        sides = part.this.unnest(), part.expression.unnest()
        if sum(name in _inputs(side) for side in sides) != 1:
            continue
        if name in _inputs(sides[0]):
            sides = sides[1], sides[0]
        if _inputs(sides[0]) - {name}:  # or it is compared with a constant
            yield part, sides


def _one_per(joined: _Joined) -> tuple[Origin, ...]:
    """The columns of which one side has one row per value, compared with themselves."""
    same = []
    for pair in joined.pairs:
        if pair.left is None or pair.right is None:
            continue
        a, b = (joined.rows.columns[column].origin for column in (pair.left, pair.right))
        if a and b and str(a) == str(b):
            same.append((pair, a))
    if keys.meets_one(joined.left, {p.left: p.nulls for p, _ in same}) or keys.meets_one(
        joined.right, {p.right: p.nulls for p, _ in same}
    ):
        return tuple(origin for _, origin in same)
    return ()


def declared(join: Join, relationships: Iterable[Relationship]) -> Relationship | None:
    """Find a relationship whose every pair of columns the join sets equal.

    The pairs have to be between the same two readings of the tables. More conditions are
    fine: they only leave rows out.
    """
    between: dict[tuple[object, ...], set[tuple[str, str]]] = {}
    for equality in join.equalities:
        for a, b in ((equality.left, equality.right), (equality.right, equality.left)):
            if a and b:
                ends = a.table, a.instance, b.table, b.instance
                between.setdefault(ends, set()).add((a.column, b.column))
    for relationship in relationships:
        pairs = set(zip(relationship.columns, relationship.to_columns, strict=True))
        for (table, _, to_table, _), equal in between.items():
            if (table, to_table) == (relationship.table, relationship.to_table) and pairs <= equal:
                return relationship
    return None


def _free_lambda_variables(body: exp.Expression) -> None:
    """Make the variables of a lambda plain names, so that they are not taken for columns."""
    for function in body.find_all(exp.Lambda):
        names = {variable.name for variable in function.expressions}
        for column in list(function.this.find_all(exp.Column)):
            if not column.table and column.name in names:
                column.replace(column.this)
            elif column.table in names:
                column.replace(exp.Dot(this=column.args["table"], expression=column.this))


def _qualify(body: exp.Expression, known: Mapping[str, Relation]) -> exp.Expression:
    schema = MappingSchema(dialect="spark")
    for name, relation in known.items():
        columns = {o.name: _parsed(o.type) for o in relation}
        schema.add_table(exp.to_table(name), columns or None, dialect="spark", normalize=False)
    new = _new_in_where(body)
    try:
        body = qualify(
            body, dialect="spark", schema=schema, quote_identifiers=False, identify=False
        )
    except SqlglotError as error:
        found = _NAMED.search(str(error))
        if found is None:
            raise Unreadable(str(error)) from error
        name = found["name"]
        names = [output.name for relation in known.values() for output in relation]
        raise Unresolved(name, names, names.count(name.lower()) > 1) from error
    # SQLGlot puts the value of `n` in SELECT v AS n ... WHERE n = 1. Spark does not know `n` there.
    kept = {column.meta.get(_NEW) for column in body.find_all(exp.Column)}
    if replaced := [name for number, name in enumerate(new) if number not in kept]:
        names = [output.name for relation in known.values() for output in relation]
        raise Unresolved(replaced[0], names, False)
    return body


def _new_in_where(body: exp.Expression) -> list[str]:
    """Mark what WHERE may name of its own SELECT, unless a table has a column of that name."""
    found = []
    for query in body.find_all(exp.Select):
        where = query.args.get("where")
        given = {column.alias.lower() for column in query.selects if column.alias}
        for column in where.find_all(exp.Column) if where and given else ():
            if not column.table and column.name.lower() in given and column.parent_select is query:
                column.meta[_NEW] = len(found)
                found.append(column.name.lower())
    return found


def _parsed(kind: str | None) -> exp.DataType:
    try:
        return exp.DataType.build(kind or "unknown", dialect="spark")
    except SqlglotError:
        return exp.DataType.build("unknown", dialect="spark")


def _outputs(scope: Scope, known: _Known) -> Relation:
    if id(scope) not in known.subqueries:
        known.subqueries[id(scope)] = _read(scope, known)
    return known.subqueries[id(scope)]


def _read(scope: Scope, known: _Known) -> Relation:
    if scope.set_operation_scopes:
        left, right = (_outputs(side, known) for side in scope.set_operation_scopes)
        return _set_operation(scope.expression, left, right)
    return _selected(scope, known)


def _columns(rows: _Rows) -> list[Output]:
    """The columns that a SELECT gives."""
    result = []
    for column in rows.scope.expression.selects:
        value = column.unalias()
        behind = rows.behind(value)
        if isinstance(column, exp.Aliases):
            result += [Output(a.name, rows=behind) for a in column.aliases]
            continue
        found = rows.output(value)
        kept = rows.columns.get(_value(value)) if rows.group is None else None
        missing = kept.missing if kept else None
        result.append(Output(column.alias_or_name, found.origin, found.type, behind, missing))
    return result


def _set_operation(query: exp.Expression, left: Relation, right: Relation) -> Relation:
    if isinstance(query, exp.Except | exp.Intersect):
        result = left  # some of its rows
        if not all(map(_alike, left, right)):
            rows = {row: row for output in left for row in output.rows}
            outputs = (
                replace(_either(a, b), rows=a.rows) for a, b in zip(left, right, strict=False)
            )
            result = Relation(outputs, keys.select(left.facts, rows), left.repeated)
    else:
        result = _union(left, right)
    names = [output.name for output in result]
    if query.args.get("distinct"):
        apart = len(set(names)) == len(names)
        facts = keys.distinct(result.facts, names) if apart else NOTHING
        return new_rows(result, facts, "distinct row")
    return result


def _union(left: Relation, right: Relation) -> Relation:
    """The rows of both. Where a value comes from the same rows on a side, so it does here."""
    made: dict[tuple[Rows, Rows], Row] = {}
    outputs, single, repeated = [], [], {}
    for a, b in zip(left, right, strict=False):
        behind = a.rows, b.rows
        if any(behind) and behind not in made:
            label = next(iter(sorted(a.rows or b.rows, key=str))).label
            made[behind] = row = Row(("union", str(len(made))), label)
            sides = [(side, rows) for side, rows in zip((left, right), behind, strict=True) if rows]
            if all(once({o.name: o for o in s}, s.facts, rows) for s, rows in sides):
                single.append(Key(frozenset([row]), False))
            for side, rows in sides:
                repeated.update((row, side.repeated[r]) for r in rows if r in side.repeated)
        rows = frozenset([made[behind]]) if any(behind) else NO_ROWS
        outputs.append(replace(_either(a, b), rows=rows, missing=None))
    required = [
        a.name
        for a, b in zip(left, right, strict=False)
        if a.name in left.facts.required and b.name in right.facts.required
    ]
    return Relation(outputs, keys.scan(single, required), repeated)


# What is known of the rows


def _selected(scope: Scope, known: _Known, watch: Plans | None = None) -> Relation:
    """What a SELECT gives. ``watch`` is told what is wrong with it."""
    query = scope.expression
    rows = _Rows(scope, known, watch)
    if not isinstance(query, exp.Select):
        return Relation()
    _read_from(rows)
    if where := query.args.get("where"):
        rows.where(_all_of(where.this))
    group = query.args.get("group")
    if group is not None or any(
        _aggregates(value) for value in (*query.selects, query.args.get("having")) if value
    ):
        _group(rows, group)
    if having := query.args.get("having"):
        rows.where(_all_of(having.this))
    for number, column in enumerate(query.selects):
        if _generates(column):
            value = column.this if isinstance(column, exp.Aliases) else column.unalias()
            rows.lists[id(value)] = rows.explode(value, f"list {number}")
    for window in query.find_all(exp.Window):
        if window.parent_select is not query:
            continue
        by = [_value(column) for column in window.args.get("partition_by") or []]
        if _numbers(window) and None not in by:
            rows.facts = keys.number(rows.facts, by, window)
        call = _plain(window.this)
        if watch and _is_sensitive(call):
            watch.count(call, rows, by)
    if qualify := query.args.get("qualify"):
        rows.where(_all_of(qualify.this))
    outputs = _columns(rows)
    names = [output.name for output in outputs]
    single = {
        c.alias_or_name: c.unalias() for c in query.selects if names.count(c.alias_or_name) == 1
    }
    if group is not None and PIVOT in group.meta:
        # The other columns are NULL where their value has no rows, a count too.
        single = {name: value for name, value in single.items() if value in group.expressions}
    behind = {row for output in outputs for row in output.rows}
    facts = keys.select(
        rows.facts,
        {name: _value(value) for name, value in single.items()}
        | {row: rows.totals.get(row, row) for row in behind},
        [name for name, value in single.items() if _constant(value)],
    )
    facts = keys.where(facts, required=[n for n, value in single.items() if _never_null(value)])
    result = Relation(outputs, facts, {r: why for r, why in rows.repeated.items() if r in behind})
    if distinct := query.args.get("distinct"):
        plain = len(set(names)) == len(names) and "*" not in names
        facts = keys.distinct(facts, names) if plain else NOTHING
        result = new_rows(result, NOTHING if distinct.args.get("on") else facts, "distinct row")
    limit = query.args.get("limit")
    if isinstance(limit, exp.Limit) and limit.expression.name == "1":
        result = Relation(result, keys.first(result.facts))
    return result


def _group(rows: _Rows, group: exp.Expression | None) -> None:
    """Turn the rows into groups, after a look at what is added up in each."""
    query, watch = rows.scope.expression, rows.watch
    by = group.expressions if group else []
    values = [_value(column) for column in by]
    subtotals = group is not None and bool(
        group.meta.get(SUBTOTALS) or any(v for k, v in group.args.items() if k != "expressions")
    )
    if watch:
        pivot = group.meta.get(PIVOT) if group else None
        same = [c for c in rows.columns if isinstance(c, tuple) and c[1] == pivot]
        # A subtotal adds up the rows of many groups.
        together = [] if subtotals else [*values, *(same if len(same) == 1 else [])]
        order = query.args.get("order")
        parts = [*query.selects, query.args.get("having"), order, query.args.get("qualify")]
        for part in parts:
            for call in _calls(part, by) if part else ():
                if _is_sensitive(call):
                    watch.count(call, rows, together)
    # A value that is not the same each time it is asked for groups by something unknown.
    unclear = subtotals or None in values
    facts = NOTHING if unclear else keys.group(rows.facts, values)
    names = ", ".join(_name(column) for column in by)
    rows.group = Row(("group",), f"({names}) group" if names else "total")
    rows.facts, rows.repeated = keys.number(facts, [], rows.group), {}


def _calls(value: exp.Expression, by: list[exp.Expression]) -> Iterator[exp.Expression]:
    """The aggregates in a value of a grouped SELECT, those inside a window's function included."""
    if isinstance(value, exp.Query) or value.unalias() in by:
        return
    if isinstance(value, exp.Window):
        inside = [*_plain(value.this).iter_expressions(), *(value.args.get("partition_by") or [])]
        if order := value.args.get("order"):
            inside.append(order)
    elif isinstance(value, exp.AggFunc | exp.WithinGroup):
        yield value
        return
    elif isinstance(value, exp.Anonymous) and not value.find(exp.AggFunc):
        # Whatever is not grouped by has to be aggregated, by a function that SQLGlot does not know.
        if any(column not in by for column in value.find_all(exp.Column)):
            yield value
        return
    else:
        inside = list(value.iter_expressions())
    for part in inside:
        yield from _calls(part, by)


def _plain(call: exp.Expression) -> exp.Expression:
    """A function without what is said about NULLs or left out by FILTER."""
    while isinstance(call, exp.IgnoreNulls | exp.RespectNulls | exp.Filter):
        call = call.this
    return call


def _is(call: exp.Expression, classes: tuple[type, ...], names: tuple[str, ...]) -> bool:
    return isinstance(call, classes) or (
        isinstance(call, exp.Anonymous) and call.name.lower() in names
    )


def _is_sensitive(call: exp.Expression) -> bool:
    """Whether a function gives something else if a row is there twice."""
    if any(isinstance(part, exp.Distinct) for part in call.iter_expressions()):
        return False
    return not _is(call, (*_SAFE, *_PLACES), (*_SAFE_NAMES, *_PLACE_NAMES))


def _read_from(rows: _Rows) -> None:
    """Read FROM and the joins."""
    query, watch = rows.scope.expression, rows.watch
    start = query.args.get("from_")
    if start is None:
        return
    if watch:
        _look_at_pivots(rows, watch)
    rows.facts = rows.add(start.this.alias_or_name)
    for join in query.args.get("joins") or []:
        name, condition = join.this.alias_or_name, join.args.get("on")
        if not isinstance(join.this, exp.Table | exp.Subquery):
            rows.inputs[name] = rows.explode(join.this, name)  # it reads the row beside it
            continue
        kind = next(
            (k for k in ("semi", "anti", "left", "right", "full")
             if k in (join.kind.lower(), join.side.lower())), "inner")  # fmt: skip
        if condition is None and kind == "inner" and (where := query.args.get("where")):
            condition = where.this  # FROM a, b WHERE a.x = b.x
        parts = list(_all_of(condition))
        before = list(rows.columns)
        right = rows.add(name)
        # A condition on one side alone leaves out rows of that side before they are joined,
        # unless the join keeps them.
        if kind in ("inner", "left", "semi", "anti"):
            alone = [part for part in parts if _inputs(part) == {name}]
            said = rows.conditions(alone)
            right = keys.where(right, **said)
            if kind == "inner":
                rows.need(said["required"] + said["constant"])
        if kind in ("inner", "right", "semi"):
            rows.where(part for part in parts if name not in _inputs(part))
        pairs = [
            pair
            for part, sides in _equalities(parts, name)
            if (pair := _pair(*sides, isinstance(part, exp.NullSafeEQ), rows))
        ]
        left = rows.facts
        if watch:
            watch.see(_Joined(join, kind, rows, parts, pairs, left, right))
        rows.facts = keys.join(kind, left, right, pairs) if not join.method else NOTHING
        number = abs(join.meta.get(_JOIN, 0))
        other = Cause(number, _label(rows, [c for c in rows.columns if c not in before]))
        rows.spread(left, other)
        rows.spread(right, Cause(number, _label(rows, before)))
        if kind in ("inner", "semi"):
            rows.need(p.left for p in pairs if not p.nulls)
        if kind == "inner":
            rows.need(p.right for p in pairs if not p.nulls)
        if kind in ("semi", "anti"):
            rows.columns = {column: rows.columns[column] for column in before}
            rows.inputs.pop(name, None)
        for column, output in rows.columns.items():
            is_left = column in before
            if kind == "full" or kind == ("right" if is_left else "left"):
                rows.columns[column] = replace(output, missing=number)
    for lateral in query.args.get("laterals") or []:
        rows.inputs[lateral.alias] = rows.explode(lateral.this, lateral.alias)


def _label(rows: _Rows, columns: Iterable[object]) -> str:
    """What the user calls the rows of one side of a join."""
    labels = {row.label for column in columns for row in rows.columns[column].rows}
    return labels.pop() if len(labels) == 1 else "joined"


def _pair(left: exp.Expression, right: exp.Expression, nulls: bool, rows: _Rows) -> Pair | None:
    """What an equality of a join says of each side."""
    a, b = rows.output(left), rows.output(right)
    named = [_value(side) if isinstance(side, exp.Column) else None for side in (left, right)]
    if all(named) and _alike(a, b):
        return Pair(*named, nulls)
    # Any other type is compared after a cast, by which two values may become one.
    fixed = [
        column if o.type in _FIXED or _alike(a, b) else None
        for column, o in zip(named, (a, b), strict=True)
    ]
    return Pair(*fixed, nulls) if any(fixed) else None


def _look_at_pivots(rows: _Rows, watch: Plans) -> None:
    """Look at what PIVOT adds up. It groups by all columns that it does not mention."""
    for name, pivot in _pivots(rows.scope).items():
        relation = _unpivoted(name, rows.scope, rows.known)
        before = _Rows(rows.scope, rows.known)
        before.columns = {(name, output.name): output for output in relation}
        before.repeated = dict(relation.repeated)
        names = {(name, output.name): output.name for output in relation}
        behind = {row: row for output in relation for row in output.rows}
        before.facts = keys.select(relation.facts, names | behind)
        calls = [call for value in pivot.expressions for call in value.find_all(exp.AggFunc)]
        read = {column.name for call in calls for column in call.find_all(exp.Column)}
        by = [(name, output.name) for output in relation if output.name not in read]
        for call in calls:
            if _is_sensitive(call):
                watch.count(call, before, by)


def _value(value: exp.Expression) -> object:
    """What a value is called in the facts. None if it may differ each time."""
    value = value.unnest()
    if isinstance(value, exp.Column):
        return value.table, value.name
    if _numbers(value):
        return value
    return None if value.find(exp.Anonymous, exp.Rand, exp.Randn, exp.Uuid) else value


def _conditions(
    parts: Iterable[exp.Expression], scope: Scope, known: _Known
) -> dict[str, list[object]]:
    """What conditions that all hold say about columns."""
    constant, equal, required = [], [], []
    for part in parts:
        opposite = isinstance(part, exp.Not)
        inner = part.this.unnest() if opposite else part
        if isinstance(inner, exp.Column):  # WHERE is_current
            constant.append(_value(inner))
        elif opposite and isinstance(inner, exp.Is) and isinstance(inner.expression, exp.Null):
            required.append(_value(inner.this))
        elif not opposite and isinstance(part, _REJECT_NULL):
            sides = part.this.unnest(), part.expression.unnest()
            named = [side for side in sides if isinstance(side, exp.Column | exp.Window)]
            required += [_value(side) for side in named]
            if isinstance(part, exp.EQ) and len(named) == 2:
                if _alike(*(_output(side, scope, known) for side in sides)):
                    equal.append(tuple(_value(side) for side in sides))
            elif isinstance(part, exp.EQ) and named:
                other = sides[1] if sides[0] is named[0] else sides[0]
                if _means_one(_output(named[0], scope, known).type, _constant(other)):
                    constant.append(_value(named[0]))
    return {
        "constant": [c for c in constant if c is not None],
        "equal": equal,
        "required": [c for c in required if c is not None],
    }


def _constant(value: exp.Expression) -> str | None:
    """The type of a value that is written out and is not NULL."""
    value = value.unnest()
    if isinstance(value, exp.Boolean):
        return "boolean"
    if isinstance(value, exp.Literal):
        return "string" if value.is_string else "int" if value.this.isdigit() else "double"
    return None


def _never_null(value: exp.Expression) -> bool:
    """Whether a value that is no column always has a value itself."""
    if isinstance(value, exp.Paren | exp.Alias):
        return _never_null(value.this)
    if isinstance(value, exp.Window):
        return isinstance(value.this, _VALUED)
    if isinstance(value, exp.Coalesce):
        return any(_never_null(part) for part in (value.this, *value.expressions))
    return isinstance(value, _VALUED) or _constant(value) is not None


def _means_one(kind: str | None, constant: str | None) -> bool:
    """Whether one value of a type equals the constant. As text, both '1' and '01' equal 1."""
    if kind is None or constant is None:
        return False
    if constant == "int":
        return kind in _INTEGERS or kind.startswith("decimal")
    return kind == constant or (constant == "string" and kind in (*_TEXT, "date", "timestamp"))


def _alike(left: Output, right: Output) -> bool:
    """Whether equal means the same for two columns: Spark compares text with a number too."""
    if left.origin and right.origin and str(left.origin) == str(right.origin):
        return True
    a, b = left.type, right.type
    if a is None or b is None:
        return False
    return a == b or (a in _INTEGERS and b in _INTEGERS)


def _numbers(value: exp.Expression) -> bool:
    """Whether a value is ``row_number() over (...)``, which SQLFrame writes as an unknown name."""
    if not isinstance(value, exp.Window):
        return False
    call = value.this
    return isinstance(call, exp.RowNumber) or (
        isinstance(call, exp.Anonymous) and call.name.lower() == "row_number"
    )


def _aggregates(column: exp.Expression) -> bool:
    return any(
        call.find_ancestor(exp.Window, exp.Query) in (None, column.find_ancestor(exp.Query))
        for call in column.find_all(exp.AggFunc)
    )


def _generates(column: exp.Expression) -> bool:
    """Whether a column may give several rows for one."""
    return column.find(exp.UDTF) is not None or any(
        call.name.lower() in _GENERATORS for call in column.find_all(exp.Anonymous)
    )


def _source(name: str, scope: Scope, known: _Known) -> Relation:
    """What an input of a query gives. Nothing is known of the columns that PIVOT makes."""
    return Relation() if name in _pivots(scope) else _unpivoted(name, scope, known)


def _unpivoted(name: str, scope: Scope, known: _Known) -> Relation:
    source = scope.sources.get(name)
    if isinstance(source, exp.Table):
        return known.get(source.name, Relation())
    return _outputs(source, known) if isinstance(source, Scope) else Relation()


def _pivots(scope: Scope) -> dict[str, exp.Pivot]:
    """The inputs that have a PIVOT or UNPIVOT."""
    query = scope.expression
    parts = (query.args.get("from_"), *(query.args.get("joins") or []))
    inputs = [part.this for part in parts if part]
    return {i.alias_or_name: i.args["pivots"][0] for i in inputs if i.args.get("pivots")}


def _either(left: Output, right: Output) -> Output:
    """A column of a union: known only as far as both sides agree."""
    a, b = left.origin, right.origin
    same = a is not None and b is not None and (a.table, a.column) == (b.table, b.column)
    return Output(
        left.name,
        replace(a, instance=("union",)) if same else None,
        common(left.type, right.type),
    )


def _output(value: exp.Expression, scope: Scope, known: _Known) -> Output:
    """What is known of a value: something for a bare column, nothing for anything else."""
    if isinstance(value, exp.Anonymous) and value.name.lower() == "from_json":
        return Output("", None, _json_type(value))
    if isinstance(value, exp.Dot | exp.Bracket):
        kind = _type_of(value, scope, known)
        return Output("", None, normalise(kind.sql("spark")) if kind else None)
    if not isinstance(value, exp.Column):
        return Output("", None, result_type(value, lambda part: _output(part, scope, known).type))
    if value.name == "*":
        return Output("")
    found = [output for output in _source(value.table, scope, known) if output.name == value.name]
    if len(found) != 1:
        return Output("")
    [output] = found
    if output.origin is None:
        return output
    here = (value.table, *output.origin.instance)
    return replace(output, origin=replace(output.origin, instance=here))


def _json_type(value: exp.Anonymous) -> str | None:
    """The type that `from_json` is told to read, when it is given as text."""
    given = value.expressions[1] if len(value.expressions) > 1 else None
    if not isinstance(given, exp.Literal) or not given.is_string:
        return None
    text = given.this.strip()
    if text.split("<")[0].lower() not in ("struct", "array", "map"):
        text = f"struct<{text}>"
    kind = _parsed(text)
    return None if kind.is_type("unknown") else normalise(kind.sql("spark"))


def _type_of(value: exp.Expression, scope: Scope, known: _Known) -> exp.DataType | None:
    """The type of a column or of a field in it, if known. A field that is not there raises."""
    if isinstance(value, exp.Paren):
        return _type_of(value.this, scope, known)
    if not isinstance(value, exp.Dot | exp.Bracket):
        name = _output(value, scope, known).type
        return _parsed(name) if name else None
    kind = _type_of(value.this, scope, known)
    if kind is None or not kind.expressions:
        return None
    if kind.is_type("map"):
        return kind.expressions[1]
    name, in_list = _field(value), False
    if kind.is_type("array"):
        # A field of an array of structs is an array of that field.
        inner = kind.expressions[0]
        if name is None or not inner.is_type("struct"):
            return inner
        kind, in_list = inner, True
    if not kind.is_type("struct") or name is None:
        return None
    fields = {field.name.lower(): field.args.get("kind") for field in kind.expressions}
    if name.lower() not in fields:
        raise Unresolved(name, list(fields), False)
    found = fields[name.lower()]
    if found is None or not in_list:
        return found
    return exp.DataType(this=exp.DType.ARRAY, expressions=[found.copy()], nested=True)


def struct_fields(kind: str | None, path: list[str]) -> tuple[bool, list[str] | None]:
    """Whether a type is known, and the names of its fields if it is a struct."""
    found: exp.DataType | None = _parsed(kind)
    for name in path:
        parts = found.expressions if found and found.is_type("struct") else []
        found = next((p.args.get("kind") for p in parts if p.name.lower() == name.lower()), None)
        if parts and found is None:
            raise Unresolved(name, [p.name for p in parts], False)
    if found is None or found.is_type("unknown"):
        return False, None
    return True, [p.name for p in found.expressions] if found.is_type("struct") else None


def _field(value: exp.Expression) -> str | None:
    if isinstance(value, exp.Dot):
        return value.expression.name
    [index, *_] = value.expressions
    return index.name if isinstance(index, exp.Literal) and index.is_string else None


def _origin(value: exp.Expression, scope: Scope, known: _Known) -> Origin | None:
    return _output(value, scope, known).origin


def _all_of(condition: exp.Expression | None) -> Iterator[exp.Expression]:
    """The parts of a condition that all have to hold."""
    if condition is None:
        return
    condition = condition.unalias().unnest()  # SQLFrame names what F.expr("a AND b") gives
    if isinstance(condition, exp.And):
        yield from _all_of(condition.this)
        yield from _all_of(condition.expression)
    else:
        yield condition


def _inputs(value: exp.Expression) -> set[str]:
    return {column.table for column in value.find_all(exp.Column)}


def _name(value: exp.Expression) -> str:
    if isinstance(value, exp.Column):
        return value.name
    plain = value.copy()
    for column in plain.find_all(exp.Column):
        column.set("table", None)  # the name of a step, which means nothing to the user
    return plain.sql("spark", normalize_functions="lower")
