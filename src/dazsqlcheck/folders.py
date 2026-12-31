"""Check every function of a project that builds a query, as its settings say."""

import os
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from dazsqlcheck.checks import Function, check
from dazsqlcheck.contract import Contract
from dazsqlcheck.discover import Source, comments, files, module_of, scan
from dazsqlcheck.errors import DazsqlcheckError
from dazsqlcheck.model import find_table
from dazsqlcheck.project import Settings
from dazsqlcheck.report import ALLOWED, ERROR, WARNING, Finding, Report


@dataclass(frozen=True)
class Target:
    """A function to check, what the settings say of it, and where it is, if that is known."""

    function: Function
    named: bool  # by the settings or by the user, and not only found
    options: dict[str, Any] = field(default_factory=dict)
    source: Source | None = None

    @property
    def place(self) -> str:
        return f"{self.path}:{self.source.line}" if self.source else ""

    @property
    def path(self) -> str:
        file = Path(self.function.file or "")
        here = Path.cwd().resolve()
        return (file.relative_to(here) if file.is_relative_to(here) else file).as_posix()


def find_targets(given: Sequence[str], settings: Settings) -> list[Target]:
    """The functions of files and folders, or named as module:function or FILE::FUNCTION.

    Without any, those of the paths in the settings, and every function that they name.
    """
    everything = not given
    searched = [(settings.folder / p).resolve() for p in settings.paths] or [settings.folder]
    if everything:
        if not (settings.paths or settings.functions):
            raise DazsqlcheckError(
                "name files, folders or functions, or set paths under [tool.dazsqlcheck]"
            )
        given = [str(p) for p in searched] if settings.paths else []
    targets: dict[tuple[str, str | None], Target] = {}

    def add(target: Target) -> None:
        key = str(target.function), target.function.file
        if key not in targets or target.named:
            targets[key] = target

    for one in given:
        if "::" in one:
            path, _, name = one.partition("::")
            add(_named(name, _read(Path(path).resolve(), settings), one))
        elif is_by_module(one):
            add(_by_module(one, searched, settings))
        else:
            for target in _read(Path(one).resolve(), settings):
                if target.named or (target.source and target.source.candidate):
                    add(target)
    if everything:
        met = {str(target.function) for target in targets.values()}
        for name in settings.functions.keys() - met:
            add(_by_module(name, searched, settings))
    if not targets:
        raise DazsqlcheckError(f"no function takes or returns a DataFrame in {', '.join(given)}")
    return list(targets.values())


def is_by_module(name: str) -> bool:
    """Whether this is ``module:function``, and not a path, which has a colon on Windows too."""
    return ":" in name and not (Path(name).exists() or "/" in name or "\\" in name)


def _read(given: Path, settings: Settings) -> list[Target]:
    found = []
    for path in files(given):
        root, module = module_of(path, given)
        for source in scan(path):
            function = Function(module, source.name, str(path), str(root))
            options = settings.functions.get(str(function))
            found.append(Target(function, options is not None, options or {}, source))
    return found


def _named(name: str, among: Iterable[Target], given: str) -> Target:
    for target in among:
        if target.function.name == name:
            return replace(target, named=True)
    raise DazsqlcheckError(f"no function {given}")


def _by_module(name: str, searched: Iterable[Path], settings: Settings) -> Target:
    """A function by its module, looked for where the project's code is."""
    for folder in searched:
        for target in _read(folder, settings) if folder.exists() else ():
            if str(target.function) == name:
                return replace(target, named=True)
    module, _, function = name.partition(":")
    return Target(Function(module, function, None), True, settings.functions.get(name, {}))


def describe_target(target: Target, contract: Contract) -> tuple[list[str], bool]:
    """How each parameter gets its table or value, and whether all do. Runs nothing."""
    if target.source is None:
        return ["  not found in the source: it is looked for when it runs"], True
    lines, complete = [], True
    tables, values = target.options.get("tables", {}), target.options.get("args", {})
    stored = {name for name, table in contract.tables.items() if table.stored}
    for p in target.source.parameters:
        if p.name in tables:
            lines.append(f"  {p.name} <- {tables[p.name]} (settings)")
        elif p.name in values:
            continue
        elif p.tag:
            known = find_table(contract.tables.values(), p.tag)
            lines.append(f"  {p.name} <- {p.tag} (annotation){'' if known else ': no such table'}")
            complete = complete and known is not None
        elif p.frame and p.name in stored:
            lines.append(f"  {p.name} <- {p.name} (name)")
        elif not (p.session or p.default):
            lines.append(f"  {p.name} has no {'table' if p.frame else 'value'}")
            complete = False
    return lines, complete


def check_targets(targets: Sequence[Target], contract: Contract) -> list[Report]:
    """Check each function, several at a time, and look for comments that allow nothing."""

    def one(target: Target) -> Report:
        report = check(target.function, contract, **target.options)
        if target.named:
            return report
        # Nobody asked for this one, so that it cannot be checked is no error.
        findings = [
            replace(f, severity=WARNING) if f.rule == "not-checked" and f.severity == ERROR else f
            for f in report.findings
        ]
        return report.having(findings)

    # Each has a process, which waits for nothing.
    with ThreadPoolExecutor(min(8, os.cpu_count() or 1)) as pool:
        reports = list(pool.map(one, targets))
    used = {
        (Path(f.file).resolve(), f.line, f.rule)
        for report in reports
        for f in report.findings
        if f.severity == ALLOWED and f.file
    }
    return [
        report.having([*report.findings, *_unused(target, report, used)])
        for target, report in zip(targets, reports, strict=True)
    ]


def _unused(
    target: Target, report: Report, used: set[tuple[Path, int | None, str]]
) -> list[Finding]:
    source, file = target.source, target.function.file
    if source is None or file is None or any(f.rule == "not-checked" for f in report.findings):
        return []
    return [
        Finding(
            "unused-allow",
            WARNING,
            f"this comment allows no {comment.rule}: remove it"
            if comment.reason
            else f"this comment gives no reason, so it allows no {comment.rule}",
            target.path,
            comment.line,
        )
        for comment in comments(Path(file))
        if source.line <= comment.line <= source.end
        and (Path(file), comment.about, comment.rule) not in used
    ]
