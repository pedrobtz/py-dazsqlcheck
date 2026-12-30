"""Read a query plan: where each column comes from, what each join compares, and which columns
identify a row.

A plan is a SQLGlot query in which every step so far is a CTE. Each step is read once, when it
is new, against the columns of the steps before it.
"""

import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, replace

from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.schema import MappingSchema

from dazsqlcheck import keys
from dazsqlcheck.keys import NOTHING, Facts, Pair
from dazsqlcheck.model import Relationship

_NAMED = re.compile(r"(?:Unknown column: |Column )[`'\"]*(?P<name>[^`'\"]+?)[`'\"]*(?:$| |\.)")
_JOIN = "dazsqlcheck_join"
_INTEGERS = ("tinyint", "smallint", "int", "bigint")
_TEXT = ("string", "varchar")
_GENERATORS = ("stack", "inline", "inline_outer", "variant_explode", "variant_explode_outer")
_REJECT_NULL = (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Like)
SUBTOTALS = "dazsqlcheck_subtotals"  # marks a GROUP BY that stands for a rollup or a cube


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
class Output:
    """A column of a step. ``type`` is None when it is not known for certain."""

    name: str
    origin: Origin | None = None
    type: str | None = None


class Relation(tuple[Output, ...]):
    """The columns of a step, and what is known of its rows, by the columns' names."""

    facts: Facts

    def __new__(cls, outputs: Iterable[Output] = (), facts: Facts = NOTHING) -> "Relation":
        made = super().__new__(cls, outputs)
        made.facts = facts
        return made


@dataclass(frozen=True)
class Equality:
    """Two columns that a join sets equal, as origins and as they are written."""

    left: Origin | None
    right: Origin | None
    names: tuple[str, str]


@dataclass(frozen=True)
class Join:
    """A join, by the equalities between the joined input and those before it."""

    equalities: tuple[Equality, ...]
    has_condition: bool
    # Columns that the join sets equal to themselves, if one side has one row per value of them.
    # Such a join repeats no row of the other side.
    one_per: tuple[Origin, ...] = ()
    single: bool = False  # one side has at most one row


class Plans:
    """The plans of one traced function."""

    def __init__(self, on_join: Callable[[Join], None], on_unknown: Callable[[str], None]) -> None:
        self.sources: dict[str, Relation] = {}  # stored tables and views
        self._on_join = on_join
        self._on_unknown = on_unknown
        self._known: dict[int, tuple[exp.Expression, Relation]] = {}
        self._joins = 0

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
                relation = Relation(
                    (replace(output, name=names[output.name]) for output in relation),
                    keys.select(relation.facts, {names[name]: name for name in names}),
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
        used = {t.name: known[t.name] for t in body.find_all(exp.Table) if t.name in known}
        body = _qualify(body, used)
        scopes = traverse_scope(body)
        for scope in scopes:
            if record and scope.expression.args.get("joins"):
                _rows(scope, used, self._see)
        for scope in scopes:
            for field in scope.find_all(exp.Dot, exp.Bracket):
                known_type = _type_of(field, scope, used)
                if record and known_type is None and isinstance(field, exp.Dot):
                    self._on_unknown(f"field {_field(field)} of a value whose type is not known")
        if record:
            for join in query.find_all(exp.Join):
                join.meta[_JOIN] = -abs(join.meta.get(_JOIN, 1))  # seen
        return _outputs(scopes[-1], used)

    def _new_join(self) -> int:
        self._joins += 1
        return self._joins

    def _see(self, joined: "_Joined") -> None:
        join, scope, known = joined.join, joined.scope, joined.known
        if join.meta.get(_JOIN, 0) < 0:
            return
        name = join.this.alias_or_name
        found = []
        for _, sides in _equalities(joined.parts, name):
            left, right = (_origin(side, scope, known) for side in sides)
            found.append(Equality(left, right, (_name(sides[0]), _name(sides[1]))))
        single = any(facts.unique([]) for facts in (joined.left, joined.right))
        self._on_join(Join(tuple(found), bool(joined.parts), _one_per(joined), single))


@dataclass(frozen=True)
class _Joined:
    """A join, with what is known of the rows on each side of it."""

    join: exp.Join
    scope: Scope
    known: Mapping[str, Relation]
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
        a, b = (_origin(exp.column(c[1], table=c[0]), joined.scope, joined.known)
                for c in (pair.left, pair.right))  # fmt: skip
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
    try:
        return qualify(
            body, dialect="spark", schema=schema, quote_identifiers=False, identify=False
        )
    except SqlglotError as error:
        found = _NAMED.search(str(error))
        if found is None:
            raise Unreadable(str(error)) from error
        name = found["name"]
        names = [output.name for relation in known.values() for output in relation]
        raise Unresolved(name, names, names.count(name.lower()) > 1) from error


def _parsed(kind: str | None) -> exp.DataType:
    try:
        return exp.DataType.build(kind or "unknown", dialect="spark")
    except SqlglotError:
        return exp.DataType.build("unknown", dialect="spark")


def _outputs(scope: Scope, known: Mapping[str, Relation]) -> Relation:
    if scope.set_operation_scopes:
        left, right = (_outputs(side, known) for side in scope.set_operation_scopes)
        return _set_operation(scope.expression, left, right)
    result = []
    for column in scope.expression.selects:
        value = column.unalias()
        if isinstance(column, exp.Aliases):
            result += [Output(name) for name in (a.name for a in column.aliases)]
        elif isinstance(value, exp.Cast):
            result.append(Output(column.alias_or_name, None, value.to.sql("spark").lower()))
        else:
            found = _output(value, scope, known)
            result.append(Output(column.alias_or_name, found.origin, found.type))
    return Relation(result, _selected(scope, known))


def _set_operation(query: exp.Expression, left: Relation, right: Relation) -> Relation:
    if isinstance(query, exp.Except | exp.Intersect) and all(map(_alike, left, right)):
        result = left  # some of its rows
    else:
        result = Relation(_either(a, b) for a, b in zip(left, right, strict=False))
    names = [output.name for output in result]
    if query.args.get("distinct") and len(set(names)) == len(names):
        return Relation(result, keys.distinct(result.facts, names))
    return result


# What is known of the rows. Here a column is a pair of its input and its name, and any other
# expression stands for itself.


def _selected(scope: Scope, known: Mapping[str, Relation]) -> Facts:
    """What is known of the rows that a SELECT gives, by the names of its columns."""
    query = scope.expression
    if not isinstance(query, exp.Select):
        return NOTHING
    facts = _rows(scope, known)
    if where := query.args.get("where"):
        facts = keys.where(facts, **_conditions(_all_of(where.this), scope, known))
    group = query.args.get("group")
    if group is not None:
        if group.meta.get(SUBTOTALS) or any(v for k, v in group.args.items() if k != "expressions"):
            return NOTHING
        values = [_value(column) for column in group.expressions]
        # A value that is not the same each time it is asked for groups by something unknown.
        facts = keys.group(facts, values) if None not in values else NOTHING
    elif query.args.get("having") or any(_aggregates(column) for column in query.selects):
        facts = keys.group(facts, [])
    if having := query.args.get("having"):
        facts = keys.where(facts, **_conditions(_all_of(having.this), scope, known))
    if any(_generates(column) for column in query.selects):
        facts = keys.repeated(facts)
    for window in query.find_all(exp.Window):
        by = [_value(column) for column in window.args.get("partition_by") or []]
        if _numbers(window) and None not in by:
            facts = keys.number(facts, by, window)
    if qualify := query.args.get("qualify"):
        facts = keys.where(facts, **_conditions(_all_of(qualify.this), scope, known))
    names = [column.alias_or_name for column in query.selects]
    single = {
        n: c.unalias() for n, c in zip(names, query.selects, strict=True) if names.count(n) == 1
    }
    facts = keys.select(
        facts,
        {name: _value(value) for name, value in single.items()},
        [name for name, value in single.items() if _constant(value)],
    )
    if distinct := query.args.get("distinct"):
        if distinct.args.get("on") or len(single) != len(names) or "*" in names:
            return facts if not distinct.args.get("on") else NOTHING
        facts = keys.distinct(facts, names)
    limit = query.args.get("limit")
    if isinstance(limit, exp.Limit) and limit.expression.name == "1":
        facts = keys.first(facts)
    return facts


def _rows(
    scope: Scope,
    known: Mapping[str, Relation],
    see: Callable[[_Joined], None] = lambda joined: None,
) -> Facts:
    """What is known of the rows that FROM and the joins give. ``see`` is told of each join."""
    query = scope.expression
    start = query.args.get("from_")
    if start is None:
        return NOTHING
    facts = _input(start.this.alias_or_name, scope, known)
    for join in query.args.get("joins") or []:
        if not isinstance(join.this, exp.Table | exp.Subquery):
            facts = keys.repeated(facts)  # LATERAL and UNNEST read the row beside them
            continue
        name, condition = join.this.alias_or_name, join.args.get("on")
        kind = next(
            (k for k in ("semi", "anti", "left", "right", "full")
             if k in (join.kind.lower(), join.side.lower())), "inner")  # fmt: skip
        if condition is None and kind == "inner" and (where := query.args.get("where")):
            condition = where.this  # FROM a, b WHERE a.x = b.x
        parts = list(_all_of(condition))
        right = _input(name, scope, known)
        # A condition on one side alone leaves out rows of that side before they are joined,
        # unless the join keeps them.
        if kind in ("inner", "left", "semi", "anti"):
            alone = [part for part in parts if _inputs(part) == {name}]
            right = keys.where(right, **_conditions(alone, scope, known))
        if kind in ("inner", "right", "semi"):
            alone = [part for part in parts if name not in _inputs(part)]
            facts = keys.where(facts, **_conditions(alone, scope, known))
        pairs = []
        for part, sides in _equalities(parts, name):
            if all(isinstance(side, exp.Column) for side in sides) and _alike(
                *(_output(side, scope, known) for side in sides)
            ):
                pairs.append(Pair(*map(_value, sides), isinstance(part, exp.NullSafeEQ)))
        see(_Joined(join, scope, known, parts, pairs, facts, right))
        facts = keys.join(kind, facts, right, pairs) if not join.method else NOTHING
    return keys.repeated(facts) if query.args.get("laterals") else facts


def _input(name: str, scope: Scope, known: Mapping[str, Relation]) -> Facts:
    relation = _source(name, scope, known)
    return keys.select(relation.facts, {(name, output.name): output.name for output in relation})


def _value(value: exp.Expression) -> object:
    """What a value is called in the facts. None if it may differ each time."""
    value = value.unnest()
    if isinstance(value, exp.Column):
        return value.table, value.name
    if _numbers(value):
        return value
    return None if value.find(exp.Anonymous, exp.Rand, exp.Randn, exp.Uuid) else value


def _conditions(
    parts: Iterable[exp.Expression], scope: Scope, known: Mapping[str, Relation]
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


def _source(name: str, scope: Scope, known: Mapping[str, Relation]) -> Relation:
    """What an input of a query gives."""
    source = scope.sources.get(name)
    if isinstance(source, exp.Table) and not source.args.get("pivots"):
        return known.get(source.name, Relation())
    if isinstance(source, Scope) and not source.pivots:
        return _outputs(source, known)
    return Relation()


def _either(left: Output, right: Output) -> Output:
    """A column of a union: known only as far as both sides agree."""
    a, b = left.origin, right.origin
    same = a is not None and b is not None and (a.table, a.column) == (b.table, b.column)
    return Output(
        left.name,
        replace(a, instance=("union",)) if same else None,
        left.type if left.type == right.type else None,
    )


def _output(value: exp.Expression, scope: Scope, known: Mapping[str, Relation]) -> Output:
    """What is known of a value: something for a bare column, nothing for anything else."""
    if isinstance(value, exp.Anonymous) and value.name.lower() == "from_json":
        return Output("", None, _json_type(value))
    if _numbers(value):
        return Output("", None, "int")
    if not isinstance(value, exp.Column) or value.name == "*":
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
    return text if text.split("<")[0].lower() in ("struct", "array", "map") else f"struct<{text}>"


def _type_of(
    value: exp.Expression, scope: Scope, known: Mapping[str, Relation]
) -> exp.DataType | None:
    """The type of a column or of a field in it, if known. A field that is not there raises."""
    if isinstance(value, exp.Paren):
        return _type_of(value.this, scope, known)
    if isinstance(value, exp.Column):
        name = _output(value, scope, known).type
        return _parsed(name) if name else None
    if not isinstance(value, exp.Dot | exp.Bracket):
        return None
    kind = _type_of(value.this, scope, known)
    if kind is None or not kind.expressions:
        return None
    if kind.is_type("map"):
        return kind.expressions[1]
    name = _field(value)
    if kind.is_type("array"):
        # A field of an array of structs is an array of that field.
        inner = kind.expressions[0]
        if name is None or not inner.is_type("struct"):
            return inner
        kind = inner
    if not kind.is_type("struct") or name is None:
        return None
    fields = {field.name.lower(): field.args.get("kind") for field in kind.expressions}
    if name.lower() not in fields:
        raise Unresolved(name, list(fields), False)
    return fields[name.lower()]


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


def _origin(value: exp.Expression, scope: Scope, known: Mapping[str, Relation]) -> Origin | None:
    return _output(value, scope, known).origin


def _all_of(condition: exp.Expression | None) -> Iterator[exp.Expression]:
    """The parts of a condition that all have to hold."""
    if condition is None:
        return
    condition = condition.unnest()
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
    return plain.sql("spark")
