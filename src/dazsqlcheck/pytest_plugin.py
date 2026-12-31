"""Fail a test that makes a report and never looks at it, so that it cannot pass by accident."""

import sys
from collections.abc import Generator
from typing import Any

import pytest


def _unread(start: int) -> list[Any]:
    # Loaded by every pytest run in the environment, so it imports nothing for those.
    module = sys.modules.get("dazsqlcheck.checks")
    made = module.created[start:] if module else []
    return [report for report in made if not report._read]


def _count() -> int:
    module = sys.modules.get("dazsqlcheck.checks")
    return len(module.created) if module else 0


def _fail(reports: list[Any]) -> None:
    __tracebackhide__ = True
    if reports:
        names = ", ".join(report.function for report in reports)
        pytest.fail(f"the report on {names} was never asserted: call assert_ok()", pytrace=False)


@pytest.hookimpl(wrapper=True)
def pytest_pyfunc_call(pyfuncitem: pytest.Function) -> Generator[None, Any, Any]:
    """Check the reports a test made, once it has passed."""
    start = _count()
    result = yield
    _fail(_unread(start))
    return result


@pytest.hookimpl(wrapper=True)
def pytest_fixture_setup(fixturedef: Any, request: Any) -> Generator[None, Any, Any]:
    """Check the reports a fixture made, when the last test that uses it is over."""
    start = _count()
    result = yield
    if made := _unread(start):
        fixturedef.addfinalizer(lambda: _fail([report for report in made if not report._read]))
    return result
