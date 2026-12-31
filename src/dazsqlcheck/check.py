"""`check()`: trace one function in a process of its own and report what is wrong with it."""

import inspect
import json
import pickle
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from dazsqlcheck.contract import Contract
from dazsqlcheck.errors import DazsqlcheckError
from dazsqlcheck.model import Relationship, Table
from dazsqlcheck.report import ALLOWABLE, ALLOWABLE_IN_PART, ERROR, Finding, Reasons, Report, allow

_BOOT = (
    "import json, sys; sys.path[:] = json.load(open(sys.argv[1], encoding='utf-8')); "
    "from dazsqlcheck.worker import main; main(sys.argv[2], sys.argv[3])"
)

created: list[Report] = []  # for the pytest plugin


@dataclass(frozen=True)
class Function:
    """Where a function is, so that another process can import it."""

    module: str
    name: str
    file: str | None

    def __str__(self) -> str:
        return f"{self.module}:{self.name}"


@dataclass(frozen=True)
class Request:
    """What the tracing process is told."""

    function: Function
    tables: tuple[Table, ...]
    relationships: tuple[Relationship, ...]
    bindings: dict[str, str | Function]
    arguments: bytes  # pickled apart: loading them may import modules that import pyspark
    readers: dict[str, str]
    writers: dict[str, str]
    key: tuple[str, ...] = ()
    returns: str | None = None
    writes: dict[str, str] = field(default_factory=dict)
    infer: bool = False


@dataclass
class Result:
    """What the tracing process answers."""

    findings: list[Finding] = field(default_factory=list)
    bindings: list[str] = field(default_factory=list)
    proven: list[str] = field(default_factory=list)
    inferred: Table | None = None  # what it returns, if that was asked for


def check(
    function: Callable[..., Any] | str,
    contract: Contract,
    /,
    *,
    tables: Mapping[str, str | Callable[..., Any]] | None = None,
    args: Mapping[str, Any] | None = None,
    allow: Mapping[str, str | Mapping[str, str]] | None = None,
    key: str | Sequence[str] | None = None,
    returns: str | None = None,
    writes: Mapping[str, str] | None = None,
    **bindings: str | Callable[..., Any],
) -> Report:
    """Run a function on empty stand-ins for its tables, and check the queries it builds.

    ``function`` is a function defined at the top of a module, or ``"module:function"``, which
    does not import the module here. Name the table of each DataFrame parameter as a keyword,
    or in ``tables``; or give another function, whose result it takes. ``args`` gives values to other parameters. ``allow`` maps a rule to the
    reason why its findings are accepted. For a rule about joins or sums it may map single ones to
    reasons, each named as the report writes it: ``{"a.x = b.y": "reason"}``. ``key`` names the
    columns of which the result has to have one row per value, and ``returns`` a table of the
    contract that the result has to match in columns, types and keys. The function may say so too,
    by ``-> Annotated[DataFrame, "key:a, b"]`` or ``"table:name"``. What is written to a table of the
    contract is compared with it; ``writes`` names the table for any other path or name.

    The function really runs, in another process, with Spark's reads and writes replaced.
    """
    reasons = _reasons(allow or {})
    traced = _locate(function)
    for argument, value in {"returns": returns, **(writes or {})}.items():
        if value is not None and not isinstance(value, str):
            raise TypeError(f"{argument}: give the name of a table, not {value!r}")
    try:
        arguments = pickle.dumps(dict(args or {}))
    except Exception as error:
        raise TypeError(f"args has to be sent to another process: {error}") from error
    result = _trace(
        Request(
            traced,
            tuple(contract.tables.values()),
            contract.relationships,
            _bindings({**(tables or {}), **bindings}),
            arguments,
            *_entry_points(),
            _key(key),
            returns,
            dict(writes or {}),
        )
    )
    report = Report(
        str(traced),
        tuple(_allow(result.findings, reasons)),
        tuple(result.bindings),
        tuple(result.proven),
        contract.verified,
    )
    created.append(report)
    return report


def infer(
    function: Callable[..., Any] | str,
    contract: Contract,
    /,
    name: str | None = None,
    **bindings: str | Callable[..., Any],
) -> tuple[Table | None, Report]:
    """The table that a function returns, as far as it can be told, and what was found.

    The table is None if the function could not be run to its end. ``name`` is what to call it.
    """
    traced = _locate(function)
    result = _trace(
        Request(
            traced,
            tuple(contract.tables.values()),
            contract.relationships,
            _bindings(bindings),
            pickle.dumps({}),
            *_entry_points(),
            infer=True,
        )
    )
    table = result.inferred and replace(result.inferred, name=name or traced.name)
    found = tuple(result.findings), tuple(result.bindings), tuple(result.proven)
    return table, Report(str(traced), *found, contract.verified)


def _bindings(given: Mapping[str, Any]) -> dict[str, str | Function]:
    result: dict[str, str | Function] = {}
    for parameter, table in given.items():
        if isinstance(table, str) and ":" not in table:
            result[parameter] = table
        elif isinstance(table, str) or callable(table):
            result[parameter] = _locate(table)
        else:
            raise TypeError(f"{parameter}: give the name of a table or a function, not {table!r}")
    return result


def _is_list(given: object) -> bool:
    return isinstance(given, Sequence)


def _key(given: str | Sequence[str] | None) -> tuple[str, ...]:
    if given is None:
        return ()
    names = (given,) if isinstance(given, str) else tuple(given) if _is_list(given) else ()
    if not names or any(not isinstance(name, str) or not name.strip() for name in names):
        raise ValueError(f"key: give the name of a column, or a list of them, not {given!r}")
    return names


_allow = allow  # `check` has a parameter of this name


def _reasons(given: Mapping[str, str | Mapping[str, str]]) -> Reasons:
    result: Reasons = {}
    for rule, value in given.items():
        if rule not in ALLOWABLE:
            raise ValueError(f"allow: {rule} cannot be allowed, only {', '.join(ALLOWABLE)}")
        if isinstance(value, Mapping) and rule not in ALLOWABLE_IN_PART:
            raise ValueError(f"allow: give one reason for {rule}, not one for each finding")
        reasons = list(value.values()) if isinstance(value, Mapping) else [value]
        if not reasons or any(not isinstance(r, str) or not r.strip() for r in reasons):
            raise ValueError(f"allow: give a reason for {rule}")
        result[rule] = dict(value) if isinstance(value, Mapping) else value
    return result


def _locate(function: Callable[..., Any] | str) -> Function:
    if isinstance(function, str):
        module, colon, name = function.partition(":")
        if not (module and colon and name):
            raise ValueError(f"{function!r}: write a function as module:function")
        return Function(module, name, None)
    if not inspect.isfunction(function):
        raise TypeError(f"{function!r} is not a Python function")
    module, name = function.__module__, function.__qualname__
    if "<" in name:
        raise ValueError(f"{name} has to be defined at the top of a module, to be imported again")
    file = getattr(sys.modules.get(module), "__file__", None)
    if module == "__main__":
        if file is None:
            raise ValueError(f"{name} was typed in: put it in a module")
        module = Path(file).stem
    return Function(module, name, file)


def _entry_points() -> tuple[dict[str, str], dict[str, str]]:
    """The readers and writers in the nearest pyproject.toml."""
    here = Path.cwd()
    path = next((p for f in (here, *here.parents) if (p := f / "pyproject.toml").is_file()), None)
    if path is None:
        return {}, {}
    try:
        config = tomllib.loads(path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as error:
        raise DazsqlcheckError(f"{path}: {error}") from error
    ours = config.get("tool", {}).get("dazsqlcheck", {})
    readers, writers = ours.get("readers", {}), ours.get("writers", {})
    for name, table in (*readers.items(), *writers.items()):
        if not isinstance(table, str) or "." not in name:
            raise DazsqlcheckError(
                f'{path}: write an entry point as "module.function" = "table", not {name!r}'
            )
    if both := readers.keys() & writers.keys():
        raise DazsqlcheckError(f"{path}: {', '.join(sorted(both))} is both a reader and a writer")
    return readers, writers


def _trace(request: Request) -> Result:
    with tempfile.TemporaryDirectory(prefix="dazsqlcheck-") as folder:
        path, question, answer = (str(Path(folder) / name) for name in ("path", "in", "out"))
        Path(path).write_text(json.dumps([str(p) for p in sys.path]), encoding="utf-8")
        Path(question).write_bytes(pickle.dumps(request))
        done = subprocess.run(
            [sys.executable, "-c", _BOOT, path, question, answer],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        if Path(answer).is_file():
            return pickle.loads(Path(answer).read_bytes())
    said = "\n".join(done.stderr.strip().splitlines()[-15:]) or "it printed no error"
    message = f"the process that traced it stopped with status {done.returncode}:\n{said}"
    return Result([Finding("not-checked", ERROR, message)])
