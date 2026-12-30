"""`check()`: trace one function in a process of its own and report what is wrong with it."""

import inspect
import json
import pickle
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dazsqlcheck.contract import Contract
from dazsqlcheck.errors import DazsqlcheckError
from dazsqlcheck.model import Relationship, Table
from dazsqlcheck.report import ALLOWABLE, ERROR, Finding, Report, allow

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
    allow: Mapping[str, str] | None = None,
    **bindings: str,
) -> Report:
    """Run a function on empty stand-ins for its tables, and check the queries it builds.

    ``function`` is a function defined at the top of a module, or ``"module:function"``, which
    does not import the module here. Name the table of each DataFrame parameter as a keyword,
    or in ``tables``. ``args`` gives values to other parameters. ``allow`` maps a rule to the
    reason why its findings are accepted.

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
            _readers(),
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


_allow = allow  # `check` has a parameter of this name


def _reasons(given: Mapping[str, str]) -> dict[str, str]:
    for rule, reason in given.items():
        if rule not in ALLOWABLE:
            raise ValueError(f"allow: {rule} cannot be allowed, only {', '.join(ALLOWABLE)}")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError(f"allow: give a reason for {rule}")
    return dict(given)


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


def _readers() -> dict[str, str]:
    """The entry points in the nearest pyproject.toml."""
    here = Path.cwd()
    for folder in (here, *here.parents):
        path = folder / "pyproject.toml"
        if path.is_file():
            try:
                config = tomllib.loads(path.read_text(encoding="utf-8"))
            except tomllib.TOMLDecodeError as error:
                raise DazsqlcheckError(f"{path}: {error}") from error
            readers = config.get("tool", {}).get("dazsqlcheck", {}).get("readers", {})
            for name, table in readers.items():
                if not isinstance(table, str) or "." not in name:
                    raise DazsqlcheckError(
                        f'{path}: write a reader as "module.function" = "table", not {name!r}'
                    )
            return dict(readers)
    return {}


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
