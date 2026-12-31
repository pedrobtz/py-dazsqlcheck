"""The findings that a project had when it started to use this package, kept in a file."""

import json
from collections import Counter
from collections.abc import Collection, Iterable
from dataclasses import replace
from pathlib import Path

from dazsqlcheck.errors import DazsqlcheckError
from dazsqlcheck.report import ERROR, KNOWN, WARNING, Finding

Entry = tuple[str, str, str]  # function, rule, and what it is about


def load(path: Path) -> Counter[Entry]:
    """Read a baseline: how often each finding was there."""
    try:
        entries = json.loads(path.read_text(encoding="utf-8"))["findings"]
        return Counter({(e["function"], e["rule"], e["what"]): int(e["count"]) for e in entries})
    except FileNotFoundError:
        raise DazsqlcheckError(f"no baseline at {path}: --update-baseline writes it") from None
    except (ValueError, TypeError, KeyError) as error:
        raise DazsqlcheckError(f"{path} is not a baseline: {error}") from error


def save(path: Path, known: Counter[Entry]) -> None:
    """Write a baseline, in an order that keeps its changes small."""
    entries = [
        {"function": function, "rule": rule, "what": what, "count": count}
        for (function, rule, what), count in sorted(known.items())
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps({"findings": entries}, indent=2, ensure_ascii=False)
    path.write_text(text + "\n", encoding="utf-8")


def of(function: str, findings: Iterable[Finding]) -> Counter[Entry]:
    """What a baseline keeps of the findings that count."""
    return Counter(_entry(function, f) for f in findings if f.severity in (ERROR, WARNING))


def mark(function: str, findings: Iterable[Finding], known: Counter[Entry]) -> list[Finding]:
    """Mark the findings that are known, and take them out of ``known``."""
    result = []
    for finding in findings:
        entry = _entry(function, finding)
        if finding.severity in (ERROR, WARNING) and known[entry] > 0:
            known[entry] -= 1
            finding = replace(finding, severity=KNOWN)
        result.append(finding)
    return result


def merge(old: Counter[Entry], new: Counter[Entry], checked: Collection[str]) -> Counter[Entry]:
    """The new findings, and the old ones of functions that were not checked now."""
    return new + Counter({entry: n for entry, n in old.items() if entry[0] not in checked})


def _entry(function: str, finding: Finding) -> Entry:
    # A message may hold the line of a join, and lines move. Then `about` is there.
    return function, finding.rule, finding.about or finding.message
