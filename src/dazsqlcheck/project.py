"""The settings of a project: ``[tool.dazsqlcheck]`` in the nearest pyproject.toml."""

import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dazsqlcheck.errors import DazsqlcheckError

_KINDS = {
    "contract": str,
    "baseline": str,
    "run": bool,
    "paths": list,
    "functions": dict,
    "readers": dict,
    "writers": dict,
}
_OPTIONS = ("tables", "args", "allow", "key", "returns", "writes")  # those of `check()`


@dataclass(frozen=True)
class Settings:
    """What pyproject.toml says. Paths are relative to its folder."""

    folder: Path = field(default_factory=Path.cwd)
    contract: str | None = None
    baseline: str | None = None
    run: bool = False
    paths: tuple[str, ...] = ()
    functions: dict[str, dict[str, Any]] = field(default_factory=dict)
    readers: dict[str, str] = field(default_factory=dict)
    writers: dict[str, str] = field(default_factory=dict)


def load_settings() -> Settings:
    """Read the nearest pyproject.toml, from the current folder up."""
    here = Path.cwd()
    path = next((p for f in (here, *here.parents) if (p := f / "pyproject.toml").is_file()), None)
    if path is None:
        return Settings()
    try:
        config = tomllib.loads(path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as error:
        raise DazsqlcheckError(f"{path}: {error}") from error
    ours = config.get("tool", {}).get("dazsqlcheck", {})
    for name, value in ours.items():
        if name not in _KINDS:
            raise DazsqlcheckError(f"{path}: no setting {name}, only {', '.join(_KINDS)}")
        if not isinstance(value, _KINDS[name]):
            raise DazsqlcheckError(f"{path}: {name} cannot be {value!r}")
    _check_entry_points(path, ours.get("readers", {}), ours.get("writers", {}))
    for name, options in ours.get("functions", {}).items():
        if name.count(":") != 1 or not isinstance(options, dict):
            raise DazsqlcheckError(f'{path}: name a function as "module:function", not {name!r}')
        if wrong := [option for option in options if option not in _OPTIONS]:
            raise DazsqlcheckError(
                f"{path}: {name} has no option {wrong[0]}, only {', '.join(_OPTIONS)}"
            )
    return Settings(path.parent, **{**ours, "paths": tuple(map(str, ours.get("paths", ())))})


def _check_entry_points(path: Path, readers: dict[str, Any], writers: dict[str, Any]) -> None:
    for name, table in (*readers.items(), *writers.items()):
        if not isinstance(table, str) or "." not in name:
            raise DazsqlcheckError(
                f'{path}: write an entry point as "module.function" = "table", not {name!r}'
            )
    if both := readers.keys() & writers.keys():
        raise DazsqlcheckError(f"{path}: {', '.join(sorted(both))} is both a reader and a writer")
