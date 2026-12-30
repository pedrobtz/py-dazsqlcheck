"""Read a query plan: where each column comes from, and what each join compares.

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

from dazsqlcheck.model import Relationship

_NAMED = re.compile(r"(?:Unknown column: |Column )[`'\"]*(?P<name>[^`'\"]+?)[`'\"]*(?:$| |\.)")
_JOIN = "dazsqlcheck_join"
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
    """The columns of a step. ``group`` names some that no two rows have in common, if known."""

    group: frozenset[str]

    def __new__(cls, outputs: Iterable[Output] = (), group: Iterable[str] = ()) -> "Relation":
        made = super().__new__(cls, outputs)
        made.group = frozenset(group)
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
    # The columns of which each side has one row per value, if they are the same columns of one
    # table. Such a join repeats no row.
    per_group: tuple[Origin, ...] = ()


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
                    (names[name] for name in relation.group),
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
            for join in scope.expression.args.get("joins") or []:
                if record and join.meta.get(_JOIN, 0) > 0:
                    self._see(join, scope, used)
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

    def _see(self, join: exp.Join, scope: Scope, known: Mapping[str, Relation]) -> None:
        if not isinstance(join.this, exp.Table | exp.Subquery):
            return  # LATERAL and UNNEST read the row beside them
        name = join.this.alias_or_name
        condition = join.args.get("on")
        if condition is None and (where := scope.expression.args.get("where")):
            condition = where.this  # FROM a, b WHERE a.x = b.x
        found, pairs = [], []
        for part in _all_of(condition):
            if not isinstance(part, exp.EQ | exp.NullSafeEQ):
                continue
            sides = part.this.unnest(), part.expression.unnest()
            if sum(name in _inputs(side) for side in sides) != 1:
                continue
            if name in _inputs(sides[0]):
                sides = sides[1], sides[0]
            if not (_inputs(sides[0]) - {name}):
                continue  # compared with a constant
            left, right = (_origin(side, scope, known) for side in sides)
            found.append(Equality(left, right, (_name(sides[0]), _name(sides[1]))))
            if left and right and str(left) == str(right):
                pairs.append((*sides, left))
        self._on_join(Join(tuple(found), condition is not None, _per_group(pairs, scope, known)))


def _per_group(
    pairs: list[tuple[exp.Expression, exp.Expression, Origin]],
    scope: Scope,
    known: Mapping[str, Relation],
) -> tuple[Origin, ...]:
    """The columns by which both sides are grouped, if the pairs compare all of them."""
    for side in (0, 1):
        inputs = {pair[side].table for pair in pairs}
        if len(inputs) != 1:
            return ()
        group = _source(inputs.pop(), scope, known).group
        if not group or not group <= {pair[side].name for pair in pairs}:
            return ()
    return tuple(origin for *_, origin in pairs)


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
        return Relation(_either(a, b) for a, b in zip(left, right, strict=False))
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
    return Relation(result, _group(scope, known))


def _group(scope: Scope, known: Mapping[str, Relation]) -> set[str]:
    """Output columns that no two rows have in common, by a GROUP BY here or before."""
    query = scope.expression
    if not isinstance(query, exp.Select) or any(
        query.args.get(part) for part in ("joins", "laterals", "pivots")
    ):
        return set()
    if any(column.find(exp.UDTF, exp.Anonymous) for column in query.selects):
        return set()  # may give several rows for one
    names = {column.unalias(): column.alias_or_name for column in reversed(query.selects)}
    group = query.args.get("group")
    if group is None:
        [name] = scope.selected_sources or [""]
        wanted = [exp.column(column, table=name) for column in _source(name, scope, known).group]
    elif group.meta.get(SUBTOTALS) or any(v for k, v in group.args.items() if k != "expressions"):
        return set()
    else:
        wanted = group.expressions
    return {names[value] for value in wanted} if all(v in names for v in wanted) else set()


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
