"""The pytest plugin: a report that nobody looks at fails its test."""

import pytest

pytest_plugins = ["pytester"]

JOB = "def f(orders):\n    return orders\n"
SETUP = """
import dazsqlcheck as dsc
import pytest

CONTRACT = dsc.Contract('''
kind: DataContract
apiVersion: v3.2.0
schema: [{name: orders, properties: [{name: id, physicalType: int}]}]
''')
"""


@pytest.mark.parametrize(
    ("body", "outcome"),
    [
        ("def test_it():\n    dsc.check('jobs:f', CONTRACT, orders='orders')", {"failed": 1}),
        (
            "def test_it():\n    dsc.check('jobs:f', CONTRACT, orders='orders').assert_ok()",
            {"passed": 1},
        ),
        (
            "def test_it():\n    assert dsc.check('jobs:f', CONTRACT, orders='orders').ok",
            {"passed": 1},
        ),
        (
            "@pytest.fixture\ndef r():\n    return dsc.check('jobs:f', CONTRACT, orders='orders')\n"
            "def test_it(r):\n    r.assert_ok()",
            {"passed": 1},
        ),
        (
            "@pytest.fixture\ndef r():\n    return dsc.check('jobs:f', CONTRACT, orders='orders')\n"
            "def test_it(r):\n    pass",
            {"passed": 1, "errors": 1},
        ),
    ],
)
def test_a_report_must_be_asserted(pytester, body, outcome):
    pytester.makepyfile(jobs=JOB, test_jobs=SETUP + body)
    result = pytester.runpytest_subprocess()
    result.assert_outcomes(**outcome)
    if outcome != {"passed": 1}:
        result.stdout.fnmatch_lines(["*assert_ok()*"])
