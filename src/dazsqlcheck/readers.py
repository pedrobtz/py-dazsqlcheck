"""Entry points: functions of other libraries that open or write a stored table."""

import importlib
import inspect
import re
import sys
from string import Formatter
from types import ModuleType
from typing import Any, NoReturn

from dazsqlcheck.layer import DataFrame, Recorder, open_table, write

_FUNCTION = re.compile(r"[\w.]+:[\w.]+")  # and not a URL


class Undeclared:
    """Something of a replaced library that nobody declared.

    A module may import it, and functions that do not use it can still be checked. Any use is a
    finding, because what the real thing would have done is not known.
    """

    __slots__ = ("_use",)

    def __init__(self, name: str, recorder: Recorder) -> None:
        def use() -> NoReturn:
            recorder.fail(
                "not-checked",
                f"{name} is used, but its module is replaced and only the functions under "
                "[tool.dazsqlcheck.readers] and [tool.dazsqlcheck.writers] in pyproject.toml "
                "are there. Declare it, or keep it in another module",
            )

        object.__setattr__(self, "_use", use)

    # SQLGlot makes a literal of any object that has one.
    __dict__ = property(lambda self: self._use())  # type: ignore[assignment]

    def __eq__(self, other: object) -> bool:
        return self is other if _in_typing() else self._use()

    def __hash__(self) -> int:
        return id(self) if _in_typing() else self._use()

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__"):  # Python and its libraries ask for these in passing
            raise AttributeError(name)
        self._use()

    def __or__(self, other: Any) -> Any:
        return self  # `Config | None` in an annotation

    __ror__ = __or__

    def __repr__(self) -> str:
        return "<undeclared>"


def _in_typing() -> bool:
    """Whether `Optional[Config]` asks, and not the user's code."""
    return sys._getframe(2).f_globals.get("__name__") == "typing"


_USES = """
    call setattr getitem setitem delitem contains len iter next bool str bytes format fspath
    int float index complex round abs neg pos invert ne lt le gt ge add radd sub rsub mul rmul
    truediv rtruediv floordiv rfloordiv mod rmod divmod rdivmod pow rpow matmul rmatmul and rand
    xor rxor lshift rlshift rshift rrshift enter exit aenter aexit await aiter
    instancecheck subclasscheck mro_entries
"""
for _name in _USES.split():
    setattr(Undeclared, f"__{_name}__", lambda self, *args, **kwargs: self._use())


class Library(ModuleType):
    """Stands in for a library. Only the declared functions work."""

    def __init__(self, name: str, recorder: Recorder) -> None:
        super().__init__(name)
        self.__dict__["_recorder"] = recorder

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__"):
            raise AttributeError(name)
        return Undeclared(f"{self.__name__}.{name}", self.__dict__["_recorder"])


def install(
    readers: dict[str, str], writers: dict[str, str], recorder: Recorder, session: Any
) -> None:
    """Replace the module of each entry point, before the user's code imports it."""
    libraries: dict[str, list[tuple[list[str], str, type[_Entry]]]] = {}
    for kind, entries in ((_Reader, readers), (_Writer, writers)):
        for path, template in entries.items():
            module, names = _split(path)
            libraries.setdefault(module, []).append((names, template, kind))
    # The real library is looked at for argument names before any of it is replaced.
    made = {
        module: [
            (
                names,
                kind(
                    ".".join((module, *names)),
                    template,
                    _signature(module, names) if _needs_names(template) else None,
                    recorder,
                    session,
                ),
            )
            for names, template, kind in functions
        ]
        for module, functions in libraries.items()
    }
    for module, functions in made.items():
        library = Library(module, recorder)
        for names, entry in functions:
            _place(library, names, entry)
        _put(module, library, recorder)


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


def _place(library: ModuleType, names: list[str], entry: "_Entry") -> None:
    owner: Any = library
    for name in names[:-1]:
        if name not in vars(owner):
            made = type(name, (), {"__init__": lambda self, *args, **kwargs: None})
            setattr(owner, name, made)
        owner = vars(owner)[name]
    setattr(owner, names[-1], entry)


def _put(name: str, library: ModuleType, recorder: Recorder) -> None:
    sys.modules[name] = library
    parts = name.split(".")
    for end in range(1, len(parts)):
        parent = ".".join(parts[:end])
        try:
            importlib.import_module(parent)
        except Exception:
            empty = Library(parent, recorder)
            empty.__path__ = []
            sys.modules[parent] = empty
    for end in range(1, len(parts)):
        child = sys.modules[".".join(parts[: end + 1])]
        setattr(sys.modules[".".join(parts[:end])], parts[end], child)


class _Entry:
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
            for _, field, _, _ in Formatter().parse(self._template):
                if field and isinstance(Formatter().get_field(field, args, named)[0], DataFrame):
                    self._recorder.fail(
                        "not-checked",
                        f"{self._path} is declared as {self._template!r}, but argument {field} "
                        "is a DataFrame",
                    )
            return self._template.format(*args, **named)
        except (IndexError, KeyError) as error:
            self._recorder.fail(
                "not-checked",
                f"{self._path} is declared as {self._template!r}, and this call has no "
                f"argument {error}. If the library cannot be imported here, name the argument by "
                "position, as {0}",
            )


class _Reader(_Entry):
    """Returns the table that the call names."""

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        name = self._table(args, kwargs)
        inside = self._recorder.find(name)
        if inside is None:  # the name of no table: a location, or a mistake
            known = self._recorder
            inside = known.location(name) if "/" in name else known.table(name)
        return open_table(self._recorder, self._session, inside)


class _Writer(_Entry):
    """Writes nothing, and records the DataFrame among its arguments as an output."""

    def __call__(self, *args: Any, **kwargs: Any) -> None:
        frames = [a for a in (*args, *kwargs.values()) if isinstance(a, DataFrame)]
        if len(frames) != 1:
            self._recorder.fail(
                "not-checked",
                f"{self._path} is declared to write a table, and this call has "
                f"{len(frames) or 'no'} DataFrame{'s' if frames else ''} among its arguments",
            )
        write(self._recorder, frames[0], self._table(args, kwargs))
