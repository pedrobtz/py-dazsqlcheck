"""PySpark without Spark: SQLFrame, made strict and bound to the tables of a contract.

This changes SQLFrame's classes in place and replaces the `pyspark` modules, so it runs only
in the process that traces one function. SQLFrame turns a misspelled attribute into a column
and picks a side for an ambiguous one. Here each of those is a finding.
"""

import copy
import difflib
import importlib
import re
import sys
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from types import ModuleType
from typing import Any, NoReturn

import sqlframe
import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.tokens import Tokenizer

from dazsqlcheck import keys
from dazsqlcheck.checks import Step
from dazsqlcheck.model import Relationship, Table, find_location, find_table
from dazsqlcheck.outputs import differences
from dazsqlcheck.plan import (
    PIVOT,
    SUBTOTALS,
    Join,
    Origin,
    Output,
    Plans,
    Relation,
    Repeat,
    Unreadable,
    Unresolved,
    declared,
    new_rows,
    struct_fields,
)
from dazsqlcheck.report import ERROR, WARNING, Finding
from dazsqlcheck.results import PYTHON_FLOAT
from dazsqlcheck.types import normalise

sqlframe.activate("standalone")

from sqlframe.base import normalize as _normalize  # noqa: E402
from sqlframe.base import types as T  # noqa: E402
from sqlframe.base.operations import Operation  # noqa: E402
from sqlframe.base.util import sqlglot_to_spark  # noqa: E402
from sqlframe.standalone import functions as F  # noqa: E402
from sqlframe.standalone.catalog import StandaloneCatalog as Catalog  # noqa: E402
from sqlframe.standalone.column import Column  # noqa: E402
from sqlframe.standalone.dataframe import StandaloneDataFrame as DataFrame  # noqa: E402
from sqlframe.standalone.group import StandaloneGroupedData as GroupedData  # noqa: E402
from sqlframe.standalone.session import StandaloneSession as Session  # noqa: E402
from sqlframe.standalone.udf import StandaloneUDFRegistration as UDFRegistration  # noqa: E402

_SELECT = Operation.SELECT
_LIBRARIES = tuple(
    str(Path(module.__file__ or "").parent) for module in (sqlframe, sqlglot, sys.modules[__name__])
)
Place = tuple[str | None, int | None]  # a file and a line
_DIGIT = re.compile(r"\d\w*")
_MADE_UP = re.compile(r"\w+__\w*__")  # SQLFrame's names: sum__amount__
_WORD = re.compile(r"[a-z_][a-z0-9_]*")

# What PySpark's DataFrame has and this layer has not. Any other name is a column's.
_UNSUPPORTED = frozenset(
    [
        "approxQuantile",
        "colRegex",
        "corr",
        "cov",
        "crosstab",
        "describe",
        "dropDuplicatesWithinWatermark",
        "executionInfo",
        "foreach",
        "foreachPartition",
        "freqItems",
        "groupingSets",
        "inputFiles",
        "isLocal",
        "isStreaming",
        "mergeInto",
        "metadataColumn",
        "observe",
        "offset",
        "pandas_api",
        "plot",
        "rdd",
        "registerTempTable",
        "sameSemantics",
        "sampleBy",
        "scalar",
        "semanticHash",
        "stat",
        "storageLevel",
        "summary",
        "to",
        "toJSON",
        "withMetadata",
        "withWatermark",
        "writeStream",
        "exists",
        "asTable",
        "sql_ctx",
        "lateralJoin",
    ]
)


class Stop(Exception):
    """The function did something that is a finding."""

    def __init__(self, finding: Finding) -> None:
        super().__init__(finding.message)
        self.finding = finding


class NoAttribute(Stop, AttributeError):
    """The same, for an attribute, so that ``hasattr`` works."""


class Recorder:
    """What the traced function did."""

    def __init__(self, tables: tuple[Table, ...], relationships: tuple[Relationship, ...]) -> None:
        self.tables, self.relationships = tables, relationships
        self.findings: list[Finding] = []
        self.proven: list[str] = []
        self.steps: list[Step] | None = None  # each call on a DataFrame, if they are wanted
        self.joins = 0
        self.outputs = 0
        self.plans = Plans(self)
        self.placed: dict[int, tuple[Place, str]] = {}  # where each join is, and its name
        self.merging = False
        self.merged: Join | None = None
        self.views: dict[str, str] = {}  # temporary views and tables written, by name
        self.stored: dict[str, str] = {}  # name inside the plan, by name in the contract
        self.targets: dict[str, str] = {}  # the tables that writes are meant for, by target
        self.written: set[str] = set()  # those of the targets that were met
        self.waiting: list[Merge] = []  # merges that are not executed yet
        self.busy = False
        self._place: Place = (None, None)
        self._at: Place | None = None
        for number, table in enumerate(tables):
            self.stored[table.name] = name = f"dazsqlcheck_{number}"
            declared_keys = [
                keys.Key(frozenset(c.lower() for c in key.columns), key.strict)
                for key in table.keys
            ]
            self.plans.sources[name] = new_rows(
                (Output(c.name.lower(), Origin(table.name, c.name), c.type) for c in table.columns),
                keys.scan(declared_keys, [c.name.lower() for c in table.columns if not c.nullable]),
                table.name,
            )

    @contextmanager
    def step(self) -> Iterator[None]:
        """One call by the user's code. SQLFrame's calls to itself are not steps."""
        self.busy, self._place = True, self._at or place()
        try:
            yield
        finally:
            self.busy = False

    @contextmanager
    def at(self, where: Place) -> Iterator[None]:
        """Take the calls made here for the user's, made at an earlier line."""
        before = self.busy, self._place, self._at
        self.busy, self._at = False, where
        try:
            yield
        finally:
            self.busy, self._place, self._at = before

    def add(self, rule: str, severity: str, message: str, about: str | None = None) -> Finding:
        file, line = self._place if self.busy else self._at or place()
        finding = Finding(rule, severity, message, file, line, about=about)
        # A loop repeats itself, and each later step holds the unknown fields of this one.
        known = [f for f in self.findings if (f.rule, f.message) == (rule, message)]
        if finding not in known and not (known and rule == "unknown"):
            self.findings.append(finding)
        return finding

    def explain(self, call: str, relation: Relation) -> None:
        """Keep what a call gives, if that is wanted."""
        if self.steps is not None:
            self.steps.append(Step(*self._place, call, _grain(relation)))

    def fail(self, rule: str, message: str) -> NoReturn:
        raise Stop(self.add(rule, ERROR, message))

    def unsupported(self, what: str, advice: str = "") -> NoReturn:
        # Recorded even if the code catches it: Spark would have gone the other way.
        message = f"{what} is not supported{advice}"
        raise NoAttribute(self.add("not-checked", ERROR, message))

    def action(self, name: str) -> None:
        self.add(
            "action",
            WARNING,
            f"{name} needs data. It got a made-up value, and only the code that ran with "
            "that value was checked",
        )

    def read(self, query: exp.Expression, *, record: bool = True) -> Relation:
        try:
            return self.plans.read(query, record=record)
        except Unresolved as error:
            self.unresolved(error.name, error.candidates, error.ambiguous)
        except Unreadable as error:
            self.fail("not-checked", f"the query cannot be analysed: {error}")

    def fields(self, query: exp.Expression, path: list[str]) -> list[str]:
        """The fields of a struct, given as a column and the fields that lead to it."""
        relation = self.read(query, record=False)
        output = next((o for o in relation if o.name.lower() == path[0].lower()), None)
        if output is None:
            self.unresolved(path[0], [o.name for o in relation], False)
        try:
            known, found = struct_fields(output.type, path[1:])
        except Unresolved as error:
            self.unresolved(error.name, error.candidates, False)
        if not known:
            self.unsupported(f"{'.'.join(path)}.*, when the type of {path[0]} is not known,")
        if found is None:
            self.fail("unknown-column", f"{'.'.join(path)}.* needs a struct")
        return found

    def unresolved(self, name: str, candidates: Iterable[str], ambiguous: bool) -> NoReturn:
        if ambiguous:
            self.fail(
                "ambiguous-column",
                f"{name} is a column of more than one input. Say which, or join by name",
            )
        candidates = list(candidates)
        if name.lower() in [c.lower() for c in candidates]:
            self.fail("unknown-column", f"no column {name} in the DataFrame it is taken from here")
        if "(" in name:
            self.fail(
                "not-checked",
                f"no column {name}. If Spark makes up that name for an expression, give the "
                "expression an alias",
            )
        self.fail("unknown-column", f"no column {name}{did_you_mean(name, candidates)}")

    # What `Plans` tells

    def opaque_field(self, what: str) -> None:
        self.add("unknown", WARNING, f"cannot tell whether it exists: {what}")

    def joined(self, join: Join) -> None:
        self.joins += 1
        about = self._name(join)
        self.placed[join.number] = self._place, about
        found = declared(join, self.relationships)
        self._compare_types(join, about)
        # A merge pairs rows and gives none, so it is looked at by itself.
        many = not (join.left_once or join.right_once or join.kind in ("semi", "anti"))
        many = many and not self.merging
        if self.merging:
            self.merged = join
        file, line = self._place
        if found and not many:
            self.proven.append(f"join {file}:{line}  {found}, declared")
            if join.kind == "inner" and not self.merging:
                self._lost(join, found)
        elif join.one_per:
            each = " and ".join(dict.fromkeys(map(str, join.one_per)))
            self.proven.append(f"join {file}:{line}  one side has one row per {each}")
        elif join.single and not join.equalities:
            self.proven.append(f"join {file}:{line}  one side has at most one row")
        elif not many:
            self.add("undeclared-join", ERROR, self._undeclared(join), about)
        else:
            why = "neither side is known to have one row for each row of the other"
            follows = f"the join follows {found}, but {why}"
            message = follows if found else self._undeclared(join, f", and {why}")
            self.add("many-to-many", ERROR, message, about)

    def _compare_types(self, join: Join, about: str) -> None:
        """Spark compares text with anything by a cast: '01' equals 1, and 'x' is lost or fails."""
        for e in join.equalities:
            texts = [kind in ("string", "varchar", "char") for kind in e.types]
            if e.left and e.right and None not in e.types and texts[0] != texts[1]:
                self.add(
                    "join-type",
                    ERROR,
                    f"{e.left} is {e.types[0]} and {e.right} is {e.types[1]}. Cast one of them, "
                    "to say which way they are compared",
                    about,
                )

    def _name(self, join: Join) -> str:
        """What `allow` calls a join."""
        if not join.equalities:
            return "no equality" if join.has_condition else "no condition"
        return " and ".join(
            " = ".join(
                str(origin) if origin else f"{name} (computed)"
                for origin, name in zip((e.left, e.right), e.names, strict=True)
            )
            for e in join.equalities
        )

    def _undeclared(self, join: Join, more: str = "") -> str:
        """Why a join is not one that the contract declares."""
        if not join.equalities:
            if join.has_condition:
                why = "it sets no column of one side equal to one of the other"
            else:
                why = "each row meets every row"
            return f"the join has {self._name(join)}: {why}{more}"
        message = f"no declared relationship covers {self._name(join)}{more}"
        if any(e.left is None or e.right is None for e in join.equalities):
            return message
        tables = {o.table for e in join.equalities for o in (e.left, e.right) if o}
        near = [r for r in self.relationships if {r.table, r.to_table} == tables]
        return message + "".join(f"\ndeclared between them: {link}" for link in near)

    def _lost(self, join: Join, link: Relationship) -> None:
        """Rows that an inner join leaves out because they point at nothing."""
        empty = [
            str(origin)
            for e in join.equalities
            for origin, nullable in zip((e.left, e.right), e.nullable, strict=True)
            if nullable and origin and origin.table == link.table and origin.column in link.columns
        ]
        if empty:
            self.add(
                "row-loss",
                WARNING,
                f"{' and '.join(dict.fromkeys(empty))} may be NULL, and an inner join leaves such "
                f"{link.table} rows out. Use a left join, or filter them out before",
                self._name(join),
            )

    def undone(self, join: int, column: str) -> None:
        (file, line), about = self.placed.get(join, ((None, None), ""))
        where = f" at {file}:{line}" if file else ""
        self.add(
            "row-loss",
            WARNING,
            f"this needs {column}, which is NULL in the rows that the outer join{where} keeps for "
            "want of a partner, so they are lost. Use an inner join, or filter before the join",
            about,
        )

    def counted_twice(self, repeat: Repeat) -> None:
        row, cause = f"{repeat.row.label} row", repeat.cause
        message = f"{repeat.call} reads {' and '.join(repeat.reads) or 'a value'}, but "
        if cause is None:
            message += f"one {row} may be there several times"
        elif cause.join is None:
            message += f"each {row} is there once per {cause.label}"
        else:
            (file, line), _ = self.placed.get(cause.join, ((None, None), ""))
            message += f"the join at {file}:{line} repeats each {row} once per {cause.label} row"
        self.add("fan-out", ERROR, f"{message}, so it counts more than once", repeat.call)

    # Tables

    def find(self, name: str) -> str | None:
        """The name inside the plan of a view or table."""
        plain = name.replace("`", "").lower()
        if plain in self.views:
            return self.views[plain]
        table = find_table((t for t in self.tables if t.stored), name)
        return self.stored[table.name] if table else None

    def table(self, name: str) -> str:
        if found := self.find(name):
            return found
        names = [n for t in self.tables if t.stored for n in (t.name, *t.aliases)]
        self.fail("unknown-table", f"no table {name} in the contract{did_you_mean(name, names)}")

    def location(self, path: Any) -> str:
        if isinstance(path, list | tuple) and len(path) == 1:
            [path] = path
        table = find_location(self.tables, str(path))
        if table:
            return self.stored[table.name]
        if written := self.views.get(str(path).rstrip("/").lower()):
            return written
        self.fail("unknown-table", f"no table of the contract is stored at {path}")


def _grain(relation: Relation) -> str:
    """What one row stands for, by the smallest keys of the columns that are left."""
    names = [output.name for output in relation]
    found = [key for key in relation.facts.keys if key.columns <= set(names)]
    if any(not key.columns for key in found):
        return "one row"
    found.sort(key=lambda key: (not key.strict, len(key.columns), sorted(map(str, key.columns))))
    texts = [
        ", ".join(name for name in names if name in key.columns)
        + ("" if key.strict or key.columns <= relation.facts.required else " if not NULL")
        for key in found[:2]
    ]
    return f"one row per {'; or per '.join(texts)}" if texts else "no key is known"


def did_you_mean(name: str, names: Iterable[str]) -> str:
    close = difflib.get_close_matches(name.lower(), [n.lower() for n in names], n=1)
    return f". Did you mean {close[0]}?" if close else ""


def place() -> Place:
    """The nearest line of the user's code."""
    frame = sys._getframe(1)
    while frame is not None:
        name = frame.f_code.co_filename
        if not name.startswith(_LIBRARIES) and not name.startswith("<") and is_code(name):
            return shorten(name), frame.f_lineno
        frame = frame.f_back
    return None, None


def is_code(file: str) -> bool:
    """Say whether a file is not part of Python itself."""
    return Path(file).parent.name != "importlib" and Path(file).name not in (
        "contextlib.py",
        "functools.py",
    )


def shorten(file: str) -> str:
    try:
        return Path(file).resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return file


# Installing


def install(recorder: Recorder) -> Session:
    """Replace `pyspark` in this process, and return the session every caller gets."""
    session = Session()
    _fix_aliases()
    _fix_branches()
    _fix_type_names()
    _fix_star()
    _fix_shared_columns()
    _fix_numbers()
    _mark_floats()
    _dataframe(recorder)
    _grouped(recorder)
    _session(recorder, session)
    _functions()
    _modules(recorder, session)
    for name, relation in recorder.plans.sources.items():
        columns = {_quoted(o.name): _type_text(o.type) for o in relation}
        session.catalog._schema.add_table(name, columns, dialect="spark")
    return session


def _mark_floats() -> None:
    """Remember which numbers were a float in Python: the same number in SQL is a decimal."""
    literal = Column._lit.__func__

    def lit(cls: Any, value: Any) -> Column:
        column = literal(cls, value)
        if isinstance(value, float):
            for number in column.expression.find_all(exp.Literal):
                number.meta[PYTHON_FLOAT] = True
        return column

    Column._lit = classmethod(lit)


def _identifier(name: str) -> exp.Identifier:
    plain = _WORD.fullmatch(name) and name.upper() not in Tokenizer.KEYWORDS
    return exp.to_identifier(name, quoted=not plain)


def _quoted(name: str) -> str:
    return _identifier(name).sql("spark")


def _type_text(kind: str | None) -> str:
    try:
        return exp.DataType.build(kind or "string", dialect="spark").sql("spark")
    except SqlglotError:
        return "string"


def open_table(recorder: Recorder, session: Session, name: str, alias: str | None = None) -> Any:
    """A DataFrame over a table or view, by its name inside the plan."""
    if view := session.temp_views.get(name):
        frame = view.copy()
    else:
        relation = recorder.plans.sources[name]
        columns = [exp.column(_identifier(o.name)) for o in relation]
        frame = session._create_df(exp.select(*columns).from_(name))
        # Columns are lower case inside the plan. This is how the contract spells them.
        frame.display_name_mapping.update(
            {_quoted(o.name): o.origin.column for o in relation if o.origin}
        )
    if alias and _WORD.fullmatch(alias.lower()):
        before, recorder.busy = recorder.busy, True
        frame = frame.alias(alias)
        recorder.busy = before
    return frame


def _fix_aliases() -> None:
    """Keep SQLFrame from replacing a column that is named like an alias of a DataFrame."""
    original = _normalize.replace_alias_name_with_cte_name

    def replace(session: Any, context: Any, id: exp.Identifier, **options: Any) -> None:
        parent = id.parent
        if isinstance(parent, exp.Column):
            if len(parent.parts) == 1 or parent.parts[0] is not id:
                return  # in `o.address.city` only `o` can be an alias
        elif isinstance(parent, exp.Alias | exp.Lambda):
            return
        for step in context.ctes:
            step.args.setdefault("sequence_id", "")  # steps written in SQL have none
        # Never drop the `d` of `d.x`: that would let x be a column of another input.
        options["remove_identifier_if_possible"] = False
        original(session, context, id, **options)

    _normalize.replace_alias_name_with_cte_name = replace


def _fix_branches() -> None:
    """Resolve ``df["x"]`` to the input that comes from ``df``.

    When the first two inputs of a join come from one DataFrame, SQLFrame takes the first of
    them for a column of any DataFrame, which would attribute it to the wrong table.
    """
    original = _normalize.replace_branch_and_sequence_ids_with_cte_name

    def replace(session: Any, context: Any, id: exp.Identifier, **options: Any) -> None:
        if id.name in session.known_branch_ids:
            used = _normalize.get_cte_names_from_from_clause(context)
            steps = [step for step in context.ctes if step.args.get("branch_id") == id.name]
            if not steps:
                return  # of the other side of a join, which is not in this query yet
            inputs = [step for step in steps if step.alias_or_name in used]
            if len(inputs) == 1:
                _normalize._set_alias_name(id, inputs[0].alias_or_name)
                return
        options["remove_identifier_if_possible"] = False  # as for aliases
        original(session, context, id, **options)

    _normalize.replace_branch_and_sequence_ids_with_cte_name = replace


def _fix_type_names() -> None:
    """Print types as Spark does, ``decimal(18,2)`` and not ``decimal(18, 2)``."""
    for kind in (T.DecimalType, T.StructType, T.ArrayType, T.MapType):
        original = kind.simpleString
        kind.simpleString = lambda self, original=original: normalise(original(self))

    def getitem(self: Any, key: Any) -> Any:
        if isinstance(key, str):
            return next(field for field in self.fields if field.name == key)
        return self.fields[key]

    T.StructType.__getitem__ = getitem
    T.StructType.__iter__ = lambda self: iter(self.fields)
    T.StructType.__len__ = lambda self: len(self.fields)
    T.StructType.fieldNames = lambda self: [field.name for field in self.fields]


def _fix_numbers() -> None:
    """Take text that starts with a digit for a name, as Spark does: a pivot makes such columns."""
    col, ensure = F.col, Column.ensure_col  # the second finds a `col` of its own

    def name(value: Any) -> Any:
        return _quoted(value) if isinstance(value, str) and _DIGIT.fullmatch(value) else value

    F.col = F.column = lambda value: col(name(value))
    Column.ensure_col = staticmethod(lambda value: ensure(name(value)))


def _fix_star() -> None:
    """Expand ``o.*`` without quoting a name twice."""
    original = DataFrame._expand_star

    def expand(self: Any, column: Any) -> Any:
        found = original(self, column)
        for item in found:
            name = item.expression.this
            if isinstance(name, exp.Identifier) and name.this.startswith("`"):
                name.set("this", name.this[1:-1].replace("``", "`"))
        return found

    DataFrame._expand_star = expand


def _fix_shared_columns() -> None:
    """Let one Column object be used twice after a join: SQLFrame marks it, then loses it."""
    original = DataFrame._resolve_ambiguous_columns

    def resolve(self: Any, columns: Any) -> None:
        each = {id(c): c for c in (columns if isinstance(columns, list) else [columns])}
        for column in each.values():
            column.expression = column.expression.copy()
        original(self, list(each.values()))

    DataFrame._resolve_ambiguous_columns = resolve


def _aliased(frame: Any) -> dict[str, list[str]]:
    """The columns that each alias of a DataFrame still names, as `alias.*` does in Spark."""
    return vars(frame).get("_dazsqlcheck_aliased", {})


def _follow_aliases(
    frame: Any, group: Any, result: Any, called: str, args: Any, kwargs: Any
) -> None:
    """Work out what the aliases name after a step. A column that is computed belongs to none."""
    before = dict(_aliased(frame))
    values = [*args, *kwargs.values()]
    present = [name.lower() for name in result._columns]
    if called == "alias":
        before = {values[0].lower(): present}
    elif called == "join":
        before |= _aliased(values[0])
    elif called.startswith("withColumn"):
        changed = values[0] if isinstance(values[0], dict) else values[:1]
        lost = {name.lower() for name in changed}
        before = {a: [n for n in names if n not in lost] for a, names in before.items()}
    elif called == "select" or group is not None:
        kept = _flat(values if group is None else group.group_by_cols)
        bare = [c for c in kept if isinstance(c, exp.Column)]
        if not any(isinstance(c, exp.Star) for c in kept):
            before = {
                a: [n for n in names if any(_is_from(c, a, n, before) for c in bare)]
                for a, names in before.items()
            }
    result._dazsqlcheck_aliased = {
        alias: [name for name in names if name in present] for alias, names in before.items()
    }


def _flat(values: Any) -> list[exp.Expression]:
    if isinstance(values, list | tuple):
        return [found for value in values for found in _flat(value)]
    return [Column.ensure_col(values).expression]


def _is_from(column: exp.Column, alias: str, name: str, aliases: dict[str, list[str]]) -> bool:
    other = column.table.lower()
    return column.name.lower() == name and (other == alias or other not in aliases)


def _spell_out_stars(recorder: Recorder, frame: Any, value: Any) -> list[Any]:
    """Replace `alias.*` and `struct.*` with the columns Spark takes them for."""
    if isinstance(value, list | tuple):
        return [found for item in value for found in _spell_out_stars(recorder, frame, item)]
    if not isinstance(value, Column) and not (isinstance(value, str) and value.endswith(".*")):
        return [value]
    star = Column.ensure_col(value).expression
    if not isinstance(star, exp.Column) or not isinstance(star.this, exp.Star) or not star.table:
        return [value]
    *path, _ = [part.name for part in star.parts]
    names = _aliased(frame).get(path[0].lower())
    if names is not None and len(path) == 1:
        columns = [name.lower() for name in frame._columns]
        return [
            F.col(_quoted(n) if columns.count(n) == 1 else f"{path[0]}.{_quoted(n)}") for n in names
        ]
    inside = path[1:] if names is not None else path
    fields = recorder.fields(frame.expression, inside)
    # An alias in quotes is not recognised as one.
    prefix = ".".join(
        [path[0], *map(_quoted, path[1:])] if names is not None else map(_quoted, path)
    )
    return [F.col(f"{prefix}.{_quoted(field)}").alias(_quoted(field)) for field in fields]


def _named_as_spark(recorder: Recorder, frame: Any, value: Any) -> Any:
    """Give an expression without an alias the name Spark gives it, not SQLFrame's."""
    if isinstance(value, list | tuple):
        return [_named_as_spark(recorder, frame, item) for item in value]
    if not isinstance(value, Column):
        return value
    expression = value.expression
    inner = expression.unalias()
    if isinstance(expression, exp.Alias):
        if expression.alias == "count(*)":  # from agg({"*": "count"})
            return Column(inner).alias("count(1)")
        if not _MADE_UP.fullmatch(expression.alias):
            return value
    if isinstance(inner, exp.Column | exp.Star | exp.Aliases | exp.Literal):
        return value
    if isinstance(inner, exp.Cast) and isinstance(inner.this, exp.Column):
        return Column(inner).alias(inner.this.name)
    if isinstance(inner, exp.Explode):  # and its subclasses
        names = ["pos"] if isinstance(inner, exp.Posexplode) else []
        types = {o.name: o.type or "" for o in recorder.read(frame.expression)}
        is_map = types.get(inner.this.name.lower(), "").startswith("map")
        return Column(inner).alias(*names, *(["key", "value"] if is_map else ["col"]))
    return Column(inner).alias(_spark_name(inner))


def _spark_name(expression: exp.Expression) -> str:
    plain = expression.copy().transform(lambda e: e.this if isinstance(e, exp.Paren) else e)
    for column in plain.find_all(exp.Column):
        column.set("table", None)
        column.this.set("quoted", False)
        if shown := column.meta.get("display_name"):
            column.this.set("this", shown)
    for part in list(plain.find_all(exp.Binary)):
        if part.parent is not None and not isinstance(part, exp.Dot | exp.Paren):
            part.replace(exp.Paren(this=part.copy()))
    text = plain.sql("spark", normalize_functions="lower")
    if isinstance(plain, exp.Binary) and not isinstance(plain, exp.Dot):
        text = f"({text})"
    return text.replace("count(*)", "count(1)").replace("'", "")


# DataFrames


def _references(value: Any) -> list[exp.Column]:
    """The columns that a value given by the user names."""
    if value is None or isinstance(value, bool | int | float):
        return []
    if isinstance(value, list | tuple | set):
        return [found for item in value for found in _references(item)]
    if isinstance(value, dict):
        return _references(list(value.values()))
    if isinstance(value, str | exp.Expression):
        value = Column.ensure_col(value)
    if not isinstance(value, Column):
        return []
    result = []
    for column in value.expression.find_all(exp.Column):
        lambdas = []
        node = column.parent
        while node is not None:
            if isinstance(node, exp.Lambda):
                lambdas += [variable.name for variable in node.expressions]
            if isinstance(node, exp.Query):
                break
            node = node.parent
        if node is None and column.name not in lambdas and not isinstance(column.this, exp.Star):
            result.append(column)
    return result


def _condition(value: Any) -> Any:
    return sqlglot.parse_one(value, dialect="spark") if isinstance(value, str) else value


def _check_names(recorder: Recorder, frame: Any, values: Any) -> None:
    """Report a name that the DataFrame has not, or has twice."""
    columns = [name.lower() for name in frame._columns]
    if "*" in columns:
        return
    for column in _references(values):
        if not column.table and (found := columns.count(column.name.lower())) != 1:
            recorder.unresolved(column.name, frame.columns, found > 1)


def _on(recorder: Recorder, frame: Any, other: Any, on: Any = None, *_: Any, **__: Any) -> None:
    items = on if isinstance(on, list | tuple) else [on]
    if any(isinstance(item, str) for item in items):
        _check_names(recorder, frame, on)
        _check_names(recorder, other, on)
        return
    both = [name.lower() for name in (*frame._columns, *other._columns)]
    for column in _references(on):
        if not column.table and (found := both.count(column.name.lower())) != 1:
            recorder.unresolved(column.name, [*frame.columns, *other.columns], found > 1)


def _columns_of(*places: int | str) -> Callable[..., Any]:
    """Pick the arguments that name columns: by position, or all of them."""

    def pick(recorder: Recorder, frame: Any, *args: Any, **kwargs: Any) -> None:
        values = [args[i] for i in places if isinstance(i, int) and i < len(args)]
        values += [kwargs[i] for i in places if isinstance(i, str) and i in kwargs]
        _check_names(recorder, frame, values if places else list(args))

    return pick


_NAMES: dict[str, Callable[..., Any]] = {
    "select": _columns_of(),
    "groupBy": _columns_of(),
    "groupby": _columns_of(),
    "cube": _columns_of(),
    "rollup": _columns_of(),
    "withColumn": _columns_of(1, "col"),
    "withColumns": _columns_of(0, "colsMap"),
    "dropDuplicates": _columns_of(0, "subset"),
    "drop_duplicates": _columns_of(0, "subset"),
    "dropna": _columns_of(2, "subset"),
    "fillna": _columns_of(1, "subset"),
    "join": _on,
}
_NAMING = ("select", "agg", "groupBy", "groupby", "cube", "rollup")
_FILTERS = ("where", "filter")
_SORTS = ("orderBy", "sort", "sortWithinPartitions")


def _dataframe(recorder: Recorder) -> None:
    plain = ("copy", "sql", "lineage", "transform")
    methods = {
        name: value
        for name in dir(DataFrame)
        if not name.startswith("_") and name not in plain
        if callable(value := getattr(DataFrame, name))
    }
    methods["sortWithinPartitions"] = DataFrame.orderBy
    methods |= _added_methods(recorder)
    for name, method in methods.items():
        if name in _FILTERS or name in _SORTS:
            method = _over_dropped_columns(recorder, method, name in _FILTERS)
        setattr(DataFrame, name, _step(recorder, method, _NAMES.get(name), name in _NAMING, name))
    DataFrame.agg = lambda self, *columns: self.groupBy().agg(*columns)  # as Spark does
    for name, returned in _ACTIONS.items():
        setattr(DataFrame, name, _action(recorder, name, returned))
    for name in ("show", "printSchema", "explain"):
        setattr(DataFrame, name, lambda self, *args, **kwargs: None)
    for name in ("cache", "persist", "unpersist", "checkpoint", "localCheckpoint"):
        setattr(DataFrame, name, lambda self, *args, **kwargs: self)
    for name in _UNSUPPORTED:
        if name in vars(DataFrame) or hasattr(DataFrame, name):
            setattr(DataFrame, name, property(_refuse(recorder, f"DataFrame.{name}")))

    original_item = DataFrame.__getitem__

    def getattribute(self: Any, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        if name in _UNSUPPORTED:
            recorder.unsupported(f"DataFrame.{name}")
        if hasattr(DataFrame, name):  # a property that failed with an AttributeError
            recorder.fail("not-checked", f"DataFrame.{name} could not be worked out")
        if name.lower() not in [column.lower() for column in self._columns]:
            # Spark raises here too, so this counts only if nothing catches it.
            message = f"no column {name}{did_you_mean(name, self.columns)}"
            raise NoAttribute(Finding("unknown-column", ERROR, message, *place()))
        return self[name]

    def getitem(self: Any, item: Any) -> Any:
        if isinstance(item, list | tuple):
            return self.select(*item)
        if isinstance(item, Column):
            return self.filter(item)
        if isinstance(item, int):
            item = self.columns[item]
        if not recorder.busy:
            with recorder.step():
                _check_names(recorder, self, item)
        name = Column.ensure_col(item).expression
        return original_item(self, _quoted(name.name)) if not name.table else Column(name)

    DataFrame.__getattr__ = getattribute
    DataFrame.__getitem__ = getitem
    DataFrame.schema = property(lambda self: _schema(recorder, self))
    DataFrame.dtypes = property(
        lambda self: [(f.name, f.dataType.simpleString()) for f in self.schema.fields]
    )
    DataFrame.write = property(lambda self: Writer(recorder, self))
    DataFrame.writeTo = lambda self, name: WriterV2(recorder, self, name)
    DataFrame.isStreaming = False


def _refuse(recorder: Recorder, what: str) -> Callable[[Any], NoReturn]:
    return lambda self: recorder.unsupported(what)


def _step(
    recorder: Recorder, method: Any, names: Any = None, renames: bool = False, called: str = ""
) -> Any:
    """Wrap a method so that a call from the user's code is checked as it is made."""

    def call(self: Any, *args: Any, **kwargs: Any) -> Any:
        if recorder.busy:
            return method(self, *args, **kwargs)
        with recorder.step():
            frame = self if isinstance(self, DataFrame) else self._df
            if called == "select":
                args = tuple(_spell_out_stars(recorder, frame, args))
            if names:
                names(recorder, self, *args, **kwargs)
            if renames:
                args = tuple(_named_as_spark(recorder, frame, arg) for arg in args)
            result = method(self, *args, **kwargs)
            if isinstance(result, DataFrame):
                relation = recorder.read(result.expression)
                recorder.explain(called, relation)
                for name, shown in result.display_name_mapping.items():
                    last = name.split(".")[-1]
                    if shown.lower().endswith(f".{last.lower()}"):  # `o.x` is called x
                        result.display_name_mapping[name] = shown[-len(last) :]
                group = None if self is frame else self
                _follow_aliases(frame, group, result, called, args, kwargs)
            elif isinstance(result, GroupedData):
                result._df._dazsqlcheck_aliased = _aliased(frame)
            return result

    # SQLFrame calls `df.select.__wrapped__` to get past its own decorator.
    call.__wrapped__ = getattr(method, "__wrapped__", method)  # type: ignore[attr-defined]
    call.__name__ = getattr(method, "__name__", "call")
    return call


def _over_dropped_columns(recorder: Recorder, method: Any, is_filter: bool) -> Any:
    """Let a filter or sort use a column that the select before it left out, as Spark does."""

    def call(self: Any, *args: Any, **kwargs: Any) -> Any:
        given = [_condition(arg) for arg in args] if is_filter else list(args)
        references = _references([given, list(kwargs.values()) if is_filter else []])
        names = [name.lower() for name in self._columns]
        missing = {c.name.lower() for c in references if c.name.lower() not in names}
        expression = self.expression
        grouped = expression.args.get("group") or expression.args.get("distinct")
        if missing and not grouped and len(set(names)) == len(names):
            inputs = recorder.plans.inputs(expression)
            owners = {m: [i for i, columns in inputs.items() if m in columns] for m in missing}
            aggregated = any(e.find(exp.AggFunc) for e in expression.expressions)
            if all(len(owner) == 1 for owner in owners.values()) and not aggregated:
                extra = [exp.column(_identifier(m), table=owner[0]) for m, owner in owners.items()]
                wide = self.copy(expression=expression.select(*extra))
                kept = [Column(exp.column(_identifier(name))) for name in names]
                return method(wide, *args, **kwargs).select(*kept)
        _check_names(recorder, self, given)
        return method(self, *args, **kwargs)

    call.__wrapped__ = getattr(method, "__wrapped__", method)  # type: ignore[attr-defined]
    return call


def _added_methods(recorder: Recorder) -> dict[str, Any]:
    """Methods of PySpark's DataFrame that SQLFrame lacks, or has with another behaviour."""
    register = DataFrame.createOrReplaceTempView
    except_all = DataFrame.exceptAll

    def renamed(self: Any, names: dict[str, str]) -> Any:
        # SQLFrame reads the names as SQL, and then does not find `sum(amount)`. Spark ignores
        # a column that is not there.
        new = {old.lower(): name for old, name in names.items()}
        columns = [
            Column(e.unalias().copy()).alias(_quoted(new[e.alias_or_name.lower()]))
            if e.alias_or_name.lower() in new
            else e.copy()
            for e in self.expression.expressions
        ]
        # `__wrapped__` keeps the inputs of a join in reach, so that `df["x"]` still finds its own.
        result = DataFrame.select.__wrapped__(self, *columns, skip_update_display_name_mapping=True)
        result.last_op = max(self.last_op, _SELECT)
        result.display_name_mapping.update({_quoted(n.lower()): n for n in new.values()})
        return result

    def view(self: Any, name: str) -> None:
        inside = f"dazsqlcheck_view_{len(self.session.temp_views)}"
        register(self, inside)
        recorder.plans.sources[inside] = recorder.read(self.expression)
        recorder.views[name.replace("`", "").rstrip("/").lower()] = inside

    def select_expr(self: Any, *texts: Any) -> Any:
        flat = [t for text in texts for t in (text if isinstance(text, list) else [text])]
        columns = [t if t.strip() == "*" else F.expr(t) for t in flat]
        columns = _spell_out_stars(recorder, self, columns)
        _check_names(recorder, self, columns)
        return self.select(*columns)

    def opaque(self: Any, function: Any, schema: Any, *_: Any, **__: Any) -> Any:
        return _opaque(recorder, self.session, "mapInPandas", schema)

    drop_nulls = DataFrame.dropna

    def dropna(self: Any, how: str = "any", thresh: Any = None, subset: Any = None) -> Any:
        names = [subset] if isinstance(subset, str) else list(subset or self.columns)
        if (
            how != "any"
            or thresh is not None
            or len({*map(str.lower, self.columns)}) < len(self.columns)
        ):
            return drop_nulls(self, how, thresh, subset)
        # SQLFrame counts the NULLs of a row, which says nothing of a single column.
        condition = F.col(_quoted(names[0])).isNotNull()
        for name in names[1:]:
            condition = condition & F.col(_quoted(name)).isNotNull()
        return self.where(condition)

    def rollup(self: Any, *columns: Any) -> Any:
        # The columns are those of groupBy, but the groups are not one row per value.
        group = self.groupBy(*columns)
        group._dazsqlcheck_subtotals = True
        return group

    def sample(self: Any, *args: Any, **kwargs: Any) -> Any:
        # With replacement, a row may come more than once.
        repeats = kwargs.get("withReplacement") or args[:1] == (True,)
        return self.union(self) if repeats else self.copy()

    return {
        "withColumnsRenamed": renamed,
        "withColumnRenamed": lambda self, old, new: renamed(self, {old: new}),
        "createOrReplaceTempView": view,
        "createTempView": view,
        "createGlobalTempView": lambda self, name: view(self, f"global_temp.{name}"),
        "createOrReplaceGlobalTempView": lambda self, name: view(self, f"global_temp.{name}"),
        "selectExpr": select_expr,
        "mapInPandas": opaque,
        "mapInArrow": opaque,
        "rollup": rollup,
        "cube": rollup,
        "dropna": dropna,
        "subtract": lambda self, other: except_all(self, other).distinct(),
        "sample": sample,
        "randomSplit": lambda self, weights, seed=None: [self.copy() for _ in weights],
        "repartition": _partitioned(recorder),
        "repartitionByRange": _partitioned(recorder),
        "coalesce": lambda self, number: self.copy(),
        "hint": lambda self, *args: self.copy(),
        "melt": DataFrame.unpivot,
    }


def _partitioned(recorder: Recorder) -> Any:
    def call(self: Any, *args: Any) -> Any:
        _check_names(recorder, self, list(args))
        return self.copy()

    return call


def _opaque(recorder: Recorder, session: Any, name: str, schema: Any) -> Any:
    recorder.add("unknown", WARNING, f"{name} runs Python: only the names of its columns are known")
    return session.createDataFrame([], schema)


def _row(frame: Any) -> Any:
    # NULL is what every column may hold, and code that reads it goes on.
    return T.Row(**dict.fromkeys(frame.columns))


def _pandas(frame: Any) -> Any:
    import pandas

    return pandas.DataFrame([dict.fromkeys(frame.columns)])


def _rows(frame: Any, number: int | None = None) -> Any:
    return [_row(frame)]


_ACTIONS: dict[str, Callable[..., Any]] = {
    "count": lambda frame: 1,
    "isEmpty": lambda frame: False,
    "collect": _rows,
    "take": _rows,
    "tail": _rows,
    "head": lambda frame, n=None: _row(frame) if n is None else [_row(frame)],
    "first": _row,
    "toLocalIterator": lambda frame, *_, **__: iter(_rows(frame)),
    "toPandas": _pandas,
}


def _action(recorder: Recorder, name: str, returned: Callable[..., Any]) -> Any:
    def call(self: Any, *args: Any, **kwargs: Any) -> Any:
        recorder.action(f"{name}()")
        return returned(self, *args, **kwargs)

    return call


class UnknownType(T.DataType):  # type: ignore[misc]
    """The type of an expression: Spark's rules for it are not built in yet."""

    def simpleString(self) -> str:
        return "unknown"

    def __repr__(self) -> str:
        return "UnknownType()"


def _schema(recorder: Recorder, frame: Any) -> Any:
    fields, unknown = [], []
    for name, output in zip(frame.columns, recorder.read(frame.expression), strict=True):
        try:
            kind = sqlglot_to_spark(exp.DataType.build(output.type or "", dialect="spark"))
        except (SqlglotError, ValueError, KeyError, NotImplementedError):
            kind = UnknownType()
            unknown.append(name)
        fields.append(T.StructField(name, kind))
    if unknown:
        recorder.add(
            "unknown", WARNING, f"the schema was read, and the type of {', '.join(unknown)} "
            "is not known"
        )  # fmt: skip
    return T.StructType(fields)


def _grouped(recorder: Recorder) -> None:
    def by_dict_or_columns(recorder: Recorder, group: Any, *columns: Any) -> None:
        if columns and isinstance(columns[0], dict):
            columns = tuple(name for name in columns[0] if name != "*")
        _check_names(recorder, group._df, list(columns))

    apply = GroupedData._get_function_applied_columns

    def applied(self: Any, name: str, columns: Any) -> Any:
        return _named_as_spark(recorder, self._df, list(apply(self, name, columns)))

    aggregate = GroupedData.agg

    def agg(self: Any, *columns: Any) -> Any:
        if self.pivot_col is None:
            result = aggregate(self, *columns)
            if vars(self).get("_dazsqlcheck_subtotals"):
                result.expression.args["group"].meta[SUBTOTALS] = True
            return result
        # SQLFrame's PIVOT loses the name of a computed group and repeats a counted column. No
        # rows are ever read, so each value's column may as well be the whole aggregate.
        if columns and isinstance(columns[0], dict):
            columns = tuple(getattr(F, how)(name) for name, how in columns[0].items())
            columns = tuple(_named_as_spark(recorder, self._df, columns))
        made = [
            Column(c.expression.unalias().copy()).alias(
                _quoted(value if len(columns) == 1 else f"{value}_{c.expression.alias}")
            )
            for value in (
                str(v).lower() if isinstance(v, bool) else str(v) for v in self.pivot_values
            )
            for c in columns
        ]
        plain = copy.copy(self)
        plain.pivot_col = plain.pivot_values = None
        result = aggregate(plain, *made)
        if group := result.expression.args.get("group"):
            group.meta[PIVOT] = str(self.pivot_col).replace("`", "").split(".")[-1].lower()
        return result

    GroupedData.agg = agg
    GroupedData._get_function_applied_columns = applied
    for name in ("agg", "count", "mean", "avg", "max", "min", "sum"):
        method = getattr(GroupedData, name)
        step = _step(recorder, method, by_dict_or_columns, name == "agg", name)
        setattr(GroupedData, name, step)
    pivot = GroupedData.pivot

    def checked_pivot(self: Any, column: str, values: Any = None) -> Any:
        if recorder.busy:
            return pivot(self, column, values)
        with recorder.step():
            _check_names(recorder, self._df, column)
            if values is None:
                recorder.unsupported("pivot() without a list of values", ": its columns are data")
            return pivot(self, column, values)

    def opaque(self: Any, function: Any, schema: Any) -> Any:
        return _opaque(recorder, self._df.session, "applyInPandas", schema)

    GroupedData.pivot = checked_pivot
    GroupedData.applyInPandas = opaque
    GroupedData.applyInArrow = opaque
    GroupedData.__getattr__ = lambda self, name: _missing(recorder, "GroupedData", name)


def _missing(recorder: Recorder, owner: str, name: str) -> NoReturn:
    if name.startswith("__"):
        raise AttributeError(name)
    recorder.unsupported(f"{owner}.{name}")


# Reading and writing


class Strict:
    """An object of which only part is imitated. Any other attribute is a finding."""

    _owner = ""

    def __init__(self, recorder: Recorder) -> None:
        self._recorder = recorder

    def __getattr__(self, name: str) -> NoReturn:
        if name in ("_jvm", "_jsparkSession", "_jsc", "_gateway", "_jdf"):
            self._recorder.unsupported(f"{self._owner}.{name}", JVM_ADVICE)
        _missing(self._recorder, self._owner, name)


JVM_ADVICE = (
    ": it calls Java. Name the function of your library that does so, and the table it "
    "returns, under [tool.dazsqlcheck.readers] in pyproject.toml"
)


class Reader(Strict):
    """``spark.read``."""

    _owner = "spark.read"

    def __init__(self, recorder: Recorder, session: Any) -> None:
        super().__init__(recorder)
        self._session, self._options = session, dict[str, Any]()

    def format(self, source: str) -> "Reader":
        return self

    schema = format

    def option(self, key: str, value: Any) -> "Reader":
        self._options[key.lower()] = value
        return self

    def options(self, **options: Any) -> "Reader":
        self._options |= {key.lower(): value for key, value in options.items()}
        return self

    def table(self, tableName: str) -> Any:
        return self._session.table(tableName)

    def load(self, path: Any = None, *_: Any, **options: Any) -> Any:
        self.options(**options)
        path = path if path is not None else self._options.get("path")
        if path is None:
            self._recorder.unsupported("load() without a path")
        name = self._recorder.location(path)
        return open_table(self._recorder, self._session, name)

    parquet = delta = orc = json = csv = text = load


class Writer(Strict):
    """``df.write``: nothing is written, and what would have been is recorded."""

    _owner = "df.write"

    def __init__(self, recorder: Recorder, frame: Any) -> None:
        super().__init__(recorder)
        self._frame, self._options = frame, dict[str, Any]()

    def option(self, key: str, value: Any) -> "Writer":
        self._options[key.lower()] = value
        return self

    def options(self, **options: Any) -> "Writer":
        self._options |= {key.lower(): value for key, value in options.items()}
        return self

    def mode(self, saveMode: Any) -> "Writer":
        return self

    format = mode

    def partitionBy(self, *columns: Any) -> "Writer":
        _check_names(self._recorder, self._frame, list(columns))
        return self

    sortBy = clusterBy = partitionBy

    def bucketBy(self, number: int, *columns: Any) -> "Writer":
        return self.partitionBy(*columns)

    def save(self, path: Any = None, *_: Any, partitionBy: Any = None, **__: Any) -> None:
        self.partitionBy(partitionBy)
        self._write(path if path is not None else self._options.get("path"))

    parquet = orc = json = csv = text = save

    def saveAsTable(self, name: str, *_: Any, partitionBy: Any = None, **__: Any) -> None:
        self.save(name, partitionBy=partitionBy)

    def insertInto(self, tableName: str, *_: Any) -> None:
        write(self._recorder, self._frame, tableName, by_place=True)

    def _write(self, target: Any) -> None:
        write(self._recorder, self._frame, target)


def write(
    recorder: Recorder,
    frame: Any,
    target: Any,
    *,
    by_place: bool = False,
    into: list[str] | None = None,
) -> None:
    """Record a write, and compare it with the table that it is meant for.

    ``by_place`` is for an INSERT, which does not look at the names of the columns. ``into``
    are the columns that it lists.
    """
    recorder.outputs += 1
    if target is not None:
        _compare_write(recorder, frame, str(target), by_place, into)
        frame.createOrReplaceTempView(str(target))  # so that it can be read back


def _compare_write(
    recorder: Recorder, frame: Any, target: str, by_place: bool, into: list[str] | None
) -> None:
    meant = recorder.targets.get(target)
    if meant:
        recorder.written.add(target)
        table = find_table(recorder.tables, meant)
    else:
        stored = [table for table in recorder.tables if table.stored]
        table = find_table(stored, target) or find_location(stored, target)
    if table is None:
        return
    relation = recorder.read(frame.expression, record=False)
    if by_place:
        names = into or [column.name for column in table.columns]
        if len(names) != len(relation):
            recorder.fail(
                "output-schema",
                f"{len(relation)} columns are written to {target}, which takes {len(names)} here",
            )
        old = {name.lower(): output.name for name, output in zip(names, relation, strict=True)}
        relation = Relation(
            (replace(o, name=n.lower()) for n, o in zip(names, relation, strict=True)),
            keys.select(relation.facts, old),
        )
    what = f"what is written to {target}"
    for rule, severity, message in differences(relation, table, what, stored=True):
        recorder.add(rule, severity, message)


class WriterV2(Strict):
    """``df.writeTo(name)``."""

    _owner = "df.writeTo()"

    def __init__(self, recorder: Recorder, frame: Any, name: str) -> None:
        super().__init__(recorder)
        self._frame, self._name = frame, name

    def option(self, *_: Any, **__: Any) -> "WriterV2":
        return self

    using = options = tableProperty = option

    def partitionedBy(self, *columns: Any) -> "WriterV2":
        _check_names(self._recorder, self._frame, list(columns))
        return self

    def append(self, *_: Any) -> None:
        write(self._recorder, self._frame, self._name)

    create = replace = createOrReplace = overwrite = overwritePartitions = append


# MERGE

BOTH, SOURCE, TARGET = "both", "source", "target"
EVOLUTION = "spark.databricks.delta.schema.autoMerge.enabled"


@dataclass(frozen=True)
class Clause:
    """One WHEN of a merge. ``values`` is None for a DELETE, and "*" for all columns."""

    kind: str
    row: str  # which side has a row, and so which columns the clause may use
    condition: Any
    values: Any
    place: Place


class Merge(Strict):
    """What ``DeltaTable.merge()`` returns, and MERGE in SQL.

    The condition is a join of the source with the target, and a clause a select from it. All of
    it is looked at when the merge is executed, as Delta does.
    """

    _owner = "DeltaMergeBuilder"

    def __init__(self, recorder: Recorder, target: Any, source: Any, condition: Any) -> None:
        super().__init__(recorder)
        self._target, self._source, self._condition = target, source, condition
        self._clauses: list[Clause] = []
        self._evolves = False
        self._place = place()
        recorder.waiting.append(self)

    def _when(self, kind: str, row: str, condition: Any, values: Any = None) -> "Merge":
        self._clauses.append(Clause(kind, row, condition, values, place()))
        return self

    def whenMatchedUpdate(self, condition: Any = None, set: Any = None) -> "Merge":
        return self._when("UPDATE", BOTH, condition, _given("set", set))

    def whenMatchedUpdateAll(self, condition: Any = None) -> "Merge":
        return self._when("UPDATE", BOTH, condition, "*")

    def whenMatchedDelete(self, condition: Any = None) -> "Merge":
        return self._when("DELETE", BOTH, condition)

    def whenNotMatchedInsert(self, condition: Any = None, values: Any = None) -> "Merge":
        return self._when("INSERT", SOURCE, condition, _given("values", values))

    def whenNotMatchedInsertAll(self, condition: Any = None) -> "Merge":
        return self._when("INSERT", SOURCE, condition, "*")

    def whenNotMatchedBySourceUpdate(self, condition: Any = None, set: Any = None) -> "Merge":
        return self._when("UPDATE", TARGET, condition, _given("set", set))

    def whenNotMatchedBySourceDelete(self, condition: Any = None) -> "Merge":
        return self._when("DELETE", TARGET, condition)

    def withSchemaEvolution(self) -> "Merge":
        self._evolves = True
        return self

    def execute(self) -> Any:
        recorder, session = self._recorder, self._target.session
        recorder.waiting.remove(self)
        with recorder.at(self._place):
            if not self._clauses:
                recorder.fail("not-checked", "a merge needs at least one WHEN clause")
            recorder.merging, recorder.merged = True, None
            try:
                both = self._target.join(self._source, _expression(self._condition))
            finally:
                recorder.merging = False
            self._check_matches(recorder.merged)
        if str(session.conf.get(EVOLUTION)).lower() == "true":
            self._evolves = True
        for clause in self._clauses:
            with recorder.at(clause.place):
                self._check(clause, {BOTH: both, SOURCE: self._source, TARGET: self._target})
        recorder.outputs += 1
        rows = ("affected", "updated", "deleted", "inserted")
        return session.createDataFrame([], ", ".join(f"num_{r}_rows bigint" for r in rows))

    def _check_matches(self, join: Join | None) -> None:
        """Delta stops if two source rows change one target row, unless both just delete it."""
        matched = [clause for clause in self._clauses if clause.row == BOTH]
        deletes = [c for c in matched if c.kind == "DELETE" and c.condition is None]
        if join is None or join.right_once or not matched or matched == deletes[:1]:
            return
        about = self._recorder.placed[join.number][1]
        self._recorder.add(
            "repeated-source",
            ERROR,
            f"several source rows may match one target row on {about}, and Delta stops with an "
            "error when they do. Group the source, or keep one row of each",
            about,
        )

    def _check(self, clause: Clause, frames: dict[str, Any]) -> None:
        used = [] if clause.condition is None else [_expression(clause.condition)]
        if clause.values == "*":
            self._check_all(clause)
        elif clause.values is not None:
            for name in clause.values:
                self._check_target(clause, name)
            used += map(_expression, clause.values.values())
        if clause.row != BOTH:
            other = {name.lower() for name in _aliased(frames[BOTH])}
            other -= {name.lower() for name in _aliased(frames[clause.row])}
            for column in _references(used):
                if column.table.lower() in other:
                    self._recorder.fail(
                        "unknown-column",
                        f"no column {column.table}.{column.name} here: this clause is for rows "
                        f"that only the {clause.row} has",
                    )
        if used:
            frames[clause.row].select(*used)

    def _check_all(self, clause: Clause) -> None:
        """`UPDATE SET *` and `INSERT *` take each column of the target from the source."""
        present = [name.lower() for name in self._source.columns]
        for name in self._target.columns:
            if present.count(name.lower()) > 1:
                self._recorder.unresolved(name, self._source.columns, True)
            if name.lower() not in present and not self._evolves:
                self._recorder.fail(
                    "unknown-column",
                    f"no column {name} in the source, and {clause.kind} of all columns takes each "
                    "column of the target from it, unless the schema may evolve",
                )

    def _check_target(self, clause: Clause, name: str) -> None:
        """The column that a clause sets."""
        column = _expression(name)
        # Read before the select, which replaces an alias by the name of a step.
        value = column.expression
        path = [p.name.lower() for p in value.parts] if isinstance(value, exp.Column) else []
        if self._evolves and path:
            own, new = ([n.lower() for n in f.columns] for f in (self._target, self._source))
            if path[0] not in own and path[0] in new:
                self._source.select(column)  # Delta adds what the source has
                return
        self._target.select(column)
        if path and path[0] in _aliased(self._target):
            path = path[1:]
        if clause.kind == "INSERT" and len(path) != 1:
            self._recorder.fail("not-checked", f"INSERT cannot set a field alone: {name}")


def _given(argument: str, values: Any) -> Any:
    """Refuse what Delta refuses."""
    if values is None:
        raise ValueError(f"{argument} cannot be None")
    for name, value in values.items():
        if not isinstance(value, str | Column):
            raise TypeError(f"the value of {name} must be a Column or an expression as text")
    return values


def _expression(value: Any) -> Any:
    return F.expr(value) if isinstance(value, str) else value


def _merge_sql(recorder: Recorder, original: Any, session: Any, merge: exp.Merge) -> Any:
    def frame(side: exp.Expression) -> Any:
        query = exp.select("*").from_(side.copy())
        if side is not merge.this and (steps := merge.args.get("with_")):
            query.set("with_", steps.copy())
        found, name = _run_sql(recorder, original, session, query), side.alias_or_name.lower()
        return found.alias(name) if _WORD.fullmatch(name) else found

    def text(value: exp.Expression) -> str:
        for column in value.find_all(exp.Column):
            if column.args.get("db") and column.table.lower() in names:
                column.set("db", None)  # catalog.schema.table.column
                column.set("catalog", None)
        return value.sql("spark")

    sides = merge.this, merge.args["using"]
    steps = merge.args.get("with_")
    named = [step.alias.lower() for step in steps.expressions] if steps else []
    if not merge.this.db and merge.this.name.lower() in named:
        recorder.fail("not-checked", f"MERGE cannot write to {merge.this.name}, a WITH query")
    names = {side.alias_or_name.lower() for side in sides}
    made = Merge(recorder, *map(frame, sides), text(merge.args["on"]))
    made._evolves = bool(merge.args.get("schema_evolution"))
    for when in merge.args["whens"].expressions:
        action = when.args["then"]
        row = BOTH if when.args.get("matched") else TARGET if when.args.get("source") else SOURCE
        condition = when.args.get("condition")
        values: Any = None
        if isinstance(action, exp.Update):
            kind = "UPDATE"
            pairs = [(e.this, e.expression) for e in action.expressions if isinstance(e, exp.EQ)]
            stars = isinstance(action.expressions[0], exp.Star)
        elif isinstance(action, exp.Insert):
            kind = "INSERT"
            stars = isinstance(action.this, exp.Star)
            columns, given = (
                [] if stars else e.expressions for e in (action.this, action.expression)
            )
            if len(columns) != len(given):
                recorder.fail(
                    "not-checked", f"INSERT names {len(columns)} columns for {len(given)} values"
                )
            pairs = list(zip(columns, given, strict=True))
        elif action.name.upper() == "DELETE":
            kind, pairs, stars = "DELETE", [], False
        else:
            recorder.unsupported(f"MERGE with {action.sql('spark')}")
        if kind != "DELETE":
            values = "*" if stars else {text(name): text(value) for name, value in pairs}
        made._when(kind, row, text(condition) if condition else None, values)
    return made.execute()


# Session


class Conf(Strict):
    """``spark.conf``."""

    _owner = "spark.conf"

    def __init__(self, recorder: Recorder) -> None:
        super().__init__(recorder)
        self._values: dict[str, Any] = {}

    def set(self, key: str, value: Any) -> None:
        self._values[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        return self._values.get(key, default)

    def unset(self, key: str) -> None:
        self._values.pop(key, None)


class Broadcast:
    def __init__(self, value: Any) -> None:
        self.value = value


class Context(Strict):
    """``spark.sparkContext``."""

    _owner = "SparkContext"
    applicationId = appName = "dazsqlcheck"

    def getOrCreate(self, *_: Any) -> "Context":
        return self

    __call__ = getOrCreate

    def setLogLevel(self, level: str) -> None:
        """Do nothing."""

    setJobDescription = setCheckpointDir = setLogLevel

    def broadcast(self, value: Any) -> Broadcast:
        return Broadcast(value)


def _session(recorder: Recorder, session: Any) -> None:
    original_sql = Session._sql
    conf, context = Conf(recorder), Context(recorder)

    def table(self: Any, tableName: str) -> Any:
        name = tableName.replace("`", "")
        return open_table(recorder, self, recorder.table(tableName), name.split(".")[-1])

    def sql(self: Any, query: Any, dialect: Any = None, qualify: bool = True) -> Any:
        if recorder.busy:
            return _run_sql(recorder, original_sql, self, query)
        with recorder.step():
            result = _run_sql(recorder, original_sql, self, query)
            if isinstance(result, DataFrame):
                recorder.explain("sql", recorder.read(result.expression, record=False))
            return result

    def missing(self: Any, name: str) -> NoReturn:
        if name in ("_jvm", "_jsparkSession", "_jsc", "_sc"):
            recorder.unsupported(f"spark.{name}", JVM_ADVICE)
        # SQLFrame asks for attributes of its own before it sets them.
        if name.startswith("_") or name in ("input_dialect", "output_dialect"):
            raise AttributeError(name)
        recorder.unsupported(f"spark.{name}")

    set_config = Session.Builder._set_config

    def configure(self: Any, key: Any = None, value: Any = None, *, map: Any = None) -> None:
        for name, setting in {**({key: value} if key else {}), **(map or {})}.items():
            conf.set(name, setting)
        set_config(self, key, value, map=map)

    Session.Builder._set_config = configure
    Session.table = table
    Session._sql = sql
    Session.read = property(lambda self: Reader(recorder, self))
    Session.conf = conf
    Session.sparkContext = context
    Session.version = "4.0.0"
    Session.stop = lambda self: None
    Session.newSession = Session.copy = lambda self: self
    Session.getActiveSession = Session.active = staticmethod(lambda: session)
    Session.__enter__ = lambda self: self
    Session.__exit__ = lambda self, *_: None
    Session.__getattr__ = missing
    UDFRegistration.register = lambda self, name, f, returnType=None: _udf(f, returnType, name)
    Catalog.tableExists = lambda self, tableName, dbName=None: bool(
        recorder.find(f"{dbName}.{tableName}" if dbName else tableName)
    )
    for name in [
        "cacheTable",
        "clearCache",
        "dropGlobalTempView",
        "dropTempView",
        "refreshByPath",
        "refreshTable",
        "setCurrentCatalog",
        "setCurrentDatabase",
        "uncacheTable",
    ]:
        setattr(Catalog, name, lambda self, *args, **kwargs: None)


def _run_sql(recorder: Recorder, original: Any, session: Any, query: Any) -> Any:
    text = query if isinstance(query, str) else query.sql("spark")
    try:
        statement = sqlglot.parse_one(text, dialect="spark")
    except SqlglotError as error:
        recorder.fail("not-checked", f"the SQL cannot be parsed: {error}")
    if isinstance(statement, exp.Merge):
        return _merge_sql(recorder, original, session, statement)
    target = None
    if isinstance(statement, exp.Create | exp.Insert) and isinstance(
        statement.expression, exp.Query
    ):
        target = statement
        body = statement.expression
        if steps := statement.args.get("with_"):
            body.set("with_", steps)
    elif isinstance(statement, exp.Query):
        body = statement
    else:
        kind = text.split(maxsplit=1)[0].upper() if text.strip() else "an empty text"
        recorder.unsupported(f"spark.sql with {kind}")
    _bind_tables(recorder, session, body)
    recorder.read(body, record=False)
    if not isinstance(body, exp.Select):
        # SQLFrame takes a union only inside a query.
        body = exp.select("*").from_(body.subquery("dazsqlcheck_union"))
    frame = original(session, body.sql("spark"))
    recorder.read(frame.expression)
    if target is None:
        return frame
    into = target.this.find(exp.Table)
    name = ".".join(part.name for part in into.parts)
    if isinstance(target, exp.Create) and target.kind == "VIEW":
        frame.createOrReplaceTempView(name)
    elif isinstance(target, exp.Create) or target.args.get("by_name"):
        write(recorder, frame, name)
    elif target.this.find(exp.Partition):
        recorder.outputs += 1
        recorder.add("unknown", WARNING, f"INSERT INTO {name} PARTITION is not compared with it")
    else:
        listed = target.this.expressions if isinstance(target.this, exp.Schema) else []
        write(recorder, frame, name, by_place=True, into=[column.name for column in listed])
    return session.createDataFrame([], "result string")


def _bind_tables(recorder: Recorder, session: Any, query: exp.Expression) -> None:
    """Point each table of a query at the contract's table, under the name it had."""
    steps = {step.alias.lower() for step in query.find_all(exp.CTE)}
    for table in list(query.find_all(exp.Table)):
        if not isinstance(table.this, exp.Identifier):
            continue  # a function that returns a table
        name = ".".join(part.name for part in table.parts)
        around = table.find_ancestor(exp.CTE)
        # `WITH orders AS (SELECT * FROM orders)` reads the table, unless it is recursive.
        own = around is not None and around.alias.lower() == name.lower()
        own = own and not around.parent.args.get("recursive")
        if (name.lower() in steps and not own) or name in session.temp_views:
            continue
        if table.db.lower() in ("delta", "parquet") and "/" in table.name:
            inside = recorder.location(table.name)
        else:
            inside = recorder.table(name)
        if not table.alias:
            table.set("alias", exp.TableAlias(this=table.this.copy()))
        table.set("this", exp.to_identifier(inside))
        table.set("db", None)
        table.set("catalog", None)
    for column in query.find_all(exp.Column):
        if column.args.get("db") and column.table.lower() not in steps:
            named = {t.alias.lower() for t in query.find_all(exp.Table)}
            if column.table.lower() in named and column.db.lower() not in named:
                column.set("db", None)
                column.set("catalog", None)


# Functions


def _udf(function: Any, returns: Any = None, name: str | None = None) -> Any:
    """A Python function as an opaque call."""
    label = name or getattr(function, "__name__", "udf")
    label = label if label.isidentifier() else "udf"

    def call(*columns: Any) -> Any:
        given = [Column.ensure_col(column).expression for column in columns]
        return Column(exp.Anonymous(this=label, expressions=given))

    call.func, call.returnType = function, returns  # type: ignore[attr-defined]
    call.asNondeterministic = lambda: call  # type: ignore[attr-defined]
    return call


def _functions() -> None:
    def udf(f: Any = None, returnType: Any = None, *_: Any, **__: Any) -> Any:
        if callable(f):
            return _udf(f, returnType)
        return lambda function: _udf(function, f or returnType)  # used as a decorator

    F.udf = F.pandas_udf = F.arrow_udf = udf
    F.broadcast = lambda df: df


class Module(ModuleType):
    """A module of which only part is imitated."""

    advice = " by this check"

    def __getattr__(self, name: str) -> NoReturn:
        if name.startswith("__"):
            raise AttributeError(name)
        raise NoAttribute(
            Finding("not-checked", ERROR, f"{self.__name__}.{name} is not supported", *place())
        )


class StorageLevel:
    """Names only: nothing is stored."""

    NONE = DISK_ONLY = DISK_ONLY_2 = DISK_ONLY_3 = MEMORY_ONLY = MEMORY_ONLY_2 = None
    MEMORY_AND_DISK = MEMORY_AND_DISK_2 = MEMORY_AND_DISK_DESER = OFF_HEAP = None


class SparkConf:
    """Settings, which change nothing here."""

    def set(self, *_: Any) -> "SparkConf":
        return self

    setAppName = setMaster = setAll = setIfMissing = set


def _modules(recorder: Recorder, session: Any) -> None:
    sql = sys.modules["pyspark.sql"]
    context = Session.sparkContext

    # SQLFrame registers some of these. The others Python would load a second time from
    # SQLFrame's folder, as classes that `isinstance` does not recognise.
    for name in ("catalog", "column", "functions", "types", "window"):
        module = importlib.import_module(f"sqlframe.standalone.{name}")
        sys.modules[f"pyspark.sql.{name}"] = module
        setattr(sql, name, module)

    def add(name: str, **members: Any) -> None:
        module = Module(name)
        vars(module).update(members)
        sys.modules[name] = module

    add("pyspark", sql=sql, SparkContext=context, SparkConf=SparkConf, StorageLevel=StorageLevel)
    vars(sys.modules["pyspark"]).update(__path__=[], __version__="4.0.0")
    add("pyspark.context", SparkContext=context)
    add("pyspark.conf", SparkConf=SparkConf)
    add("pyspark.storagelevel", StorageLevel=StorageLevel)
    errors = {
        name: type(name, (Exception,), {})
        for name in ("PySparkException", "AnalysisException", "ParseException", "PythonException",
                     "IllegalArgumentException", "PySparkTypeError", "PySparkValueError")
    }  # fmt: skip
    add("pyspark.errors", **errors)
    add("pyspark.sql.utils", **errors)
    add("pyspark.sql.connect", __path__=[])
    add("pyspark.sql.connect.dataframe", DataFrame=DataFrame)
    add("pyspark.sql.connect.session", SparkSession=Session)
    for name in ("context", "conf", "storagelevel", "errors"):
        setattr(sys.modules["pyspark"], name, sys.modules[f"pyspark.{name}"])
    sys.modules.pop("pyspark.testing", None)

    class DeltaTable(Strict):
        """``delta.tables.DeltaTable``, for reading and merging."""

        _owner = "DeltaTable"

        def __init__(self, frame: Any) -> None:
            super().__init__(recorder)
            self._frame = frame

        @classmethod
        def forPath(cls, spark: Any, path: str, *_: Any) -> "DeltaTable":
            return cls(open_table(recorder, session, recorder.location(path)))

        @classmethod
        def forName(cls, spark: Any, name: str) -> "DeltaTable":
            return cls(session.table(name))

        def alias(self, name: str) -> "DeltaTable":
            return DeltaTable(self._frame.alias(name))

        def toDF(self) -> Any:
            return self._frame

        def merge(self, source: Any, condition: Any) -> Merge:
            return Merge(recorder, self._frame, source, condition)

    add("delta", DeltaTable=DeltaTable, __path__=[])
    add("delta.tables", DeltaTable=DeltaTable, DeltaMergeBuilder=Merge)
