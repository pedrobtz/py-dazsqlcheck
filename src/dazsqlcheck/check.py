"""`check()`: trace one function in a process of its own and report what is wrong with it."""

import inspect
import json
import pickle
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dazsqlcheck.contract import Contract
from dazsqlcheck.errors import DazsqlcheckError
from dazsqlcheck.model import Relationship, Table
from dazsqlcheck.report import ALLOWABLE, ALLOWABLE_IN_PART, ERROR, Finding, Reasons, Report, allow

# Named in the design for later. Taking them for parameters now would change meaning then.
_LATER = ("returns", "writes")
_BOOT = (
    "import json, sys; sys.path[:] = json.load(open(sys.argv[1], encoding='utf-8')); "
    "from dazsqlcheck.worker import main; main(sys.argv[2], sys.argv[3])"
)

created: list[Report] = []  # for the pytest plugin


@dataclass(frozen=True)
class Request:
    """What the tracing process is told."""

    module: str
    name: str
    file: str | None
    tables: tuple[Table, ...]
    relationships: tuple[Relationship, ...]
    bindings: dict[str, str]
    arguments: bytes  # pickled apart: loading them may import modules that import pyspark
    readers: dict[str, str]
    writers: dict[str, str]
    key: tuple[str, ...]


@dataclass
class Result:
    """What the tracing process answers."""

    findings: list[Finding] = field(default_factory=list)
    bindings: list[str] = field(default_factory=list)
    proven: list[str] = field(default_factory=list)


def check(
    function: Callable[..., Any] | str,
    contract: Contract,
    /,
    *,
    tables: Mapping[str, str] | None = None,
    args: Mapping[str, Any] | None = None,
    allow: Mapping[str, str | Mapping[str, str]] | None = None,
    key: str | Sequence[str] | None = None,
    **bindings: str,
) -> Report:
    """Run a function on empty stand-ins for its tables, and check the queries it builds.

    ``function`` is a function defined at the top of a module, or ``"module:function"``, which
    does not import the module here. Name the table of each DataFrame parameter as a keyword,
    or in ``tables``. ``args`` gives values to other parameters. ``allow`` maps a rule to the
    reason why its findings are accepted. For a rule about joins or sums it may map single ones to
    reasons, each named as the report writes it: ``{"a.x = b.y": "reason"}``. ``key`` names the
    columns of which the result has to have one row per value. The function may say so too, by
    ``-> Annotated[DataFrame, "key:a, b"]``.

    The function really runs, in another process, with Spark's reads and writes replaced.
    """
    for name in _LATER:
        if name in bindings:
            raise TypeError(
                f"{name}= is not supported yet. For a parameter of that name use tables={{...}}"
            )
    reasons = _reasons(allow or {})
    module, name, file = _locate(function)
    named = {**(tables or {}), **bindings}
    for parameter, table in named.items():
        if not isinstance(table, str):
            raise TypeError(f"{parameter}: give the name of a table, not {table!r}")
    try:
        arguments = pickle.dumps(dict(args or {}))
    except Exception as error:
        raise TypeError(f"args has to be sent to another process: {error}") from error
    result = _trace(
        Request(
            module,
            name,
            file,
            tuple(contract.tables.values()),
            contract.relationships,
            named,
            arguments,
            *_entry_points(),
            _key(key),
        )
    )
    report = Report(
        f"{module}:{name}",
        tuple(_allow(result.findings, reasons)),
        tuple(result.bindings),
        tuple(result.proven),
    )
    created.append(report)
    return report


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


def _locate(function: Callable[..., Any] | str) -> tuple[str, str, str | None]:
    if isinstance(function, str):
        module, colon, name = function.partition(":")
        if not (module and colon and name):
            raise ValueError(f"{function!r}: write a function as module:function")
        return module, name, None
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
    return module, name, file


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
