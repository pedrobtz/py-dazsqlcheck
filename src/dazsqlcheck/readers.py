"""Entry points: functions of other libraries that return a stored table."""

import importlib
import inspect
import re
import sys
from collections.abc import Callable
from string import Formatter
from types import ModuleType
from typing import Any

from dazsqlcheck.layer import Recorder, open_table

_FUNCTION = re.compile(r"[\w.]+:[\w.]+")  # and not a URL
_MISSING = re.compile(r"cannot import name '(\w+)' from '([\w.]+)'")

Opener = Callable[[str, tuple[Any, ...], dict[str, Any]], Any]


class Library(ModuleType):
    """Stands in for a library. Only the declared functions are there."""

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__"):
            raise AttributeError(name)
        raise AttributeError(undeclared(self.__name__, name))


def undeclared(module: str, name: str) -> str:
    return (
        f"{module}.{name} is used, but {module} is replaced and only the functions under "
        "[tool.dazsqlcheck.readers] in pyproject.toml are there. Declare it, or keep it in "
        "another module"
    )


def explain(error: BaseException) -> str | None:
    """Say more about a failed import from a replaced library."""
    found = _MISSING.search(str(error))
    if isinstance(error, ImportError) and found:
        name, module = found.groups()
        if isinstance(sys.modules.get(module), Library):
            return undeclared(module, name)
    return None


def install(readers: dict[str, str], recorder: Recorder, session: Any) -> None:
    """Replace the module of each entry point, before the user's code imports it."""
    libraries: dict[str, list[tuple[list[str], str, inspect.Signature | None]]] = {}
    for path, template in readers.items():
        module, names = _split(path)
        signature = _signature(module, names) if _needs_names(template) else None
        libraries.setdefault(module, []).append((names, template, signature))
    for module, functions in libraries.items():
        library = Library(module)
        for names, template, signature in functions:
            reader = _Reader(".".join((module, *names)), template, signature, recorder, session)
            _place(library, names, reader)
        _put(module, library)


def _split(path: str) -> tuple[str, list[str]]:
    """Split ``acme.lake.Client.read``: a class starts with a capital, a module does not."""
    parts = path.split(".")
    at = next((i for i, part in enumerate(parts) if part[:1].isupper()), len(parts) - 1)
    at = min(max(at, 1), len(parts) - 1)
    return ".".join(parts[:at]), parts[at:]


def _needs_names(template: str) -> bool:
    if _FUNCTION.fullmatch(template):
        return False
    return any(name and not name.isdigit() for _, name, _, _ in Formatter().parse(template))


def _signature(module: str, names: list[str]) -> inspect.Signature | None:
    """The real function's signature, if its library can be imported."""
    try:
        owner: Any = importlib.import_module(module)
        for name in names[:-1]:
            owner = getattr(owner, name)
        signature = inspect.signature(getattr(owner, names[-1]))
        plain = inspect.isclass(owner) and inspect.isfunction(
            inspect.getattr_static(owner, names[-1])
        )
    except Exception:  # whatever a library does without Spark
        return None
    if plain:  # drop self
        return signature.replace(parameters=list(signature.parameters.values())[1:])
    return signature


def _place(library: ModuleType, names: list[str], reader: "_Reader") -> None:
    owner: Any = library
    for name in names[:-1]:
        if name not in vars(owner):
            made = type(name, (), {"__init__": lambda self, *args, **kwargs: None})
            setattr(owner, name, made)
        owner = vars(owner)[name]
    setattr(owner, names[-1], reader)


def _put(name: str, library: ModuleType) -> None:
    sys.modules[name] = library
    parts = name.split(".")
    for end in range(1, len(parts)):
        parent = ".".join(parts[:end])
        try:
            importlib.import_module(parent)
        except Exception:
            empty = Library(parent)
            empty.__path__ = []
            sys.modules[parent] = empty
    for end in range(1, len(parts)):
        child = sys.modules[".".join(parts[: end + 1])]
        setattr(sys.modules[".".join(parts[:end])], parts[end], child)


class _Reader:
    """A declared function or method. It is no plain function, so it is never given ``self``."""

    def __init__(
        self,
        path: str,
        template: str,
        signature: inspect.Signature | None,
        recorder: Recorder,
        session: Any,
    ) -> None:
        self._path, self._template, self._signature = path, template, signature
        self._recorder, self._session = recorder, session

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        name = self._table(args, kwargs)
        inside = self._recorder.find(name)
        if inside is None:  # the name of no table: a location, or a mistake
            known = self._recorder
            inside = known.location(name) if "/" in name else known.table(name)
        return open_table(self._recorder, self._session, inside)

    def _table(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
        if _FUNCTION.fullmatch(self._template):
            module, _, function = self._template.partition(":")
            return str(getattr(importlib.import_module(module), function)(*args, **kwargs))
        named = dict(kwargs)
        if self._signature:
            bound = self._signature.bind(*args, **kwargs)
            bound.apply_defaults()
            named |= bound.arguments
        try:
            return self._template.format(*args, **named)
        except (IndexError, KeyError) as error:
            self._recorder.fail(
                "not-checked",
                f"{self._path} is declared to return {self._template!r}, and this call has no "
                f"argument {error}. If the library cannot be imported here, name the argument by "
                "position, as {0}",
            )
