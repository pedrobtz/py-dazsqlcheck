"""What a check found, and how a test asserts it."""

import warnings
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, replace

from dazsqlcheck.model import Verified

ERROR, WARNING, ALLOWED = "error", "warning", "allowed"
KNOWN = "known"  # it is in the baseline

# Rules that may be allowed. The others mean that the code is wrong or was not checked, and
# tracing stops there, so allowing one would pass code that nobody looked at.
ALLOWABLE_IN_PART = (
    "undeclared-join",
    "many-to-many",
    "fan-out",
    "row-loss",
    "repeated-source",
    "join-type",
)
ALLOWABLE = (*ALLOWABLE_IN_PART, "action", "unknown")


class PartlyCheckedWarning(UserWarning):
    """A test passed, but part of its function was not checked, or a join may lose rows."""


@dataclass(frozen=True)
class Finding:
    """One thing wrong with a function, or one thing that could not be checked."""

    rule: str
    severity: str
    message: str
    file: str | None = None
    line: int | None = None
    reason: str | None = None
    about: str | None = None  # what `allow` calls it, when a rule can be allowed in part

    def __str__(self) -> str:
        place = f"  {self.file}:{self.line}" if self.file else ""
        reason = f"\n          allowed: {self.reason}" if self.reason else ""
        message = self.message.replace("\n", "\n          ")
        return f"  {self.severity:<8}{self.rule}{place}\n          {message}{reason}"


class Report:
    """The result of `check()`. Call `assert_ok()` on it.

    Under pytest, a report that nothing looks at fails its test.
    """

    def __init__(
        self,
        function: str,
        findings: tuple[Finding, ...],
        bindings: tuple[str, ...] = (),
        proven: tuple[str, ...] = (),
        verified: Verified | None = None,
    ) -> None:
        self.function = function
        self.bindings = bindings
        self.proven = proven
        self.verified = verified
        self._findings = findings
        self._read = False

    @property
    def findings(self) -> tuple[Finding, ...]:
        """Everything found, in the order it was met."""
        self._read = True
        return self._findings

    @property
    def ok(self) -> bool:
        """Whether there is no error. Warnings do not count."""
        return not any(finding.severity == ERROR for finding in self.findings)

    def assert_ok(self) -> None:
        """Fail the test if there is an error, and warn if there is a warning."""
        __tracebackhide__ = True
        if not self.ok:
            raise AssertionError(f"\n{self}")
        if any(finding.severity == WARNING for finding in self.findings):
            warnings.warn(f"\n{self}", PartlyCheckedWarning, stacklevel=2)

    def __str__(self) -> str:
        lines = [self.function]
        lines += [f"  bound   {binding}" for binding in self.bindings]
        lines += [str(finding) for finding in self._findings]
        lines += [f"  proven  {fact}" for fact in self.proven]
        if self.proven:
            lines.append(f"  Keys and relationships are those of the contract{self._tested()}.")
        return "\n".join([*lines, count(self._findings)])

    def having(self, findings: Iterable[Finding]) -> "Report":
        """The same report with other findings."""
        made = Report(self.function, tuple(findings), self.bindings, self.proven, self.verified)
        self._read = True
        return made

    def _tested(self) -> str:
        if self.verified is None:
            return ", never tested on the data"
        if self.verified.current:
            return f", tested on the data on {self.verified.date}"
        return f", and have changed since they were tested on the data on {self.verified.date}"

    def __repr__(self) -> str:
        return f"<Report {self.function}: {len(self._findings)} findings>"


def count(findings: Iterable[Finding]) -> str:
    """Say how many errors and warnings there are, and how many were known."""
    found = Counter(finding.severity for finding in findings)
    parts = [
        f"{found[severity]} {severity}{'' if found[severity] == 1 else 's'}"
        for severity in (ERROR, WARNING)
    ]
    return ", ".join(parts + ([f"{found[KNOWN]} known"] if found[KNOWN] else []))


Reasons = dict[str, str | dict[str, str]]


def allow(findings: list[Finding], reasons: Reasons) -> list[Finding]:
    """Mark the findings that are allowed, and report an allowance that matches none."""
    result = list(findings)
    for rule, given in reasons.items():
        for about, reason in given.items() if isinstance(given, dict) else [(None, given)]:
            found = [
                i
                for i, f in enumerate(findings)
                if f.rule == rule and (about is None or _parts(about) == _parts(f.about or ""))
            ]
            for i in found:
                result[i] = replace(findings[i], severity=ALLOWED, reason=reason)
            if not found:
                on = f" on {about}" if about else ""
                message = f"no {rule}{on} was found: remove it"
                result.append(Finding("unused-allow", WARNING, message))
    return result


def _parts(about: str) -> list[list[str]]:
    """The equalities of a join, whatever their order and that of their sides; or a sum."""
    text = " ".join(about.lower().split())
    return sorted(sorted(pair.split(" = ")) for pair in text.split(" and "))
