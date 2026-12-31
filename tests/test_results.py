"""The types of expressions, against what Spark answered (`ask_spark.py`)."""

import json
import subprocess
import sys
from pathlib import Path

import pytest
from spark_says import SAYS

# Runs apart, because it replaces `pyspark`.
_READ = """
import json, sys
sys.path[:0] = [sys.argv[1]]
from ask_spark import COLUMNS, cases
from dazsqlcheck import layer
from dazsqlcheck.model import Column, Table

table = Table("t", tuple(Column(name, kind) for name, kind in COLUMNS.items()))
recorder = layer.Recorder((table,), ())
session = layer.install(recorder)
from pyspark.sql import Window
from pyspark.sql import functions as F

t = layer.open_table(recorder, session, recorder.find("t"))
whole = Window.partitionBy("s")
names = {
    "F": F, "W": whole, "O": whole.orderBy("i"),
    "union": lambda a, b: t.select(a).unionAll(t.select(b)),
}
found = {}
for case in cases():
    try:
        value = eval(case, names)
        frame = value if case.startswith("union(") else t.select(value.alias("value"))
        [output] = recorder.read(frame.expression, record=False)
        found[case] = output.type
    except Exception as error:
        found[case] = f"error: {error}"
print(json.dumps(found))
"""


@pytest.fixture(scope="module")
def found():
    done = subprocess.run(
        [sys.executable, "-c", _READ, str(Path(__file__).parent)],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def _squeezed(kind):
    return kind.replace(" ", "") if kind else kind


def test_no_type_is_wrong(found):
    """Where ANSI mode changes the answer, either would be wrong for someone."""
    wrong = {
        case: (kind, SAYS[case])
        for case, kind in found.items()
        if kind is not None and any(_squeezed(kind) != a for a in SAYS[case] if a is not None)
    }
    assert wrong == {}


# A `cast` in the code settles these.
UNKNOWN = {
    'F.col("p18") * -1', 'F.expr("p18 * -1")', 'F.col("p18") * -F.lit(1)',
    'F.expr("coalesce(p38, CAST(s AS DECIMAL(38,0)))")', 'F.expr("day + INTERVAL 1 HOUR")',
    "F.lit(None)", 'F.expr("NULL")', 'F.expr("1.5")', 'F.expr("p18 * 1.19")', 'F.expr("p18 * s")',
    'F.expr("s / 2")', 'F.expr("percentile(i, array(0.5))")', 'F.expr("try_divide(i, 2)")',
    'F.expr("day - day")', 'F.pmod("i", F.lit(2))', 'F.array_union("ints", "ints")',
    'F.sequence("i", "i")', 'F.map_keys("m")', 'F.map_values("m")', 'F.create_map("s", "i")',
    'F.named_struct(F.lit("a"), "i")', 'F.transform("ints", lambda x: x + 1)',
    'F.aggregate("ints", F.lit(0), lambda a, x: a + x)', 'F.expr("explode(sequence(1, 3))")',
    'F.expr("i & big")', 'F.sum("s")', 'F.sum("at")', 'F.avg("s")', 'F.avg("at")',
}  # fmt: skip


def test_which_types_are_not_known(found):
    unknown = {case for case, kind in found.items() if kind is None and None not in SAYS[case]}
    unknown -= {case for case in unknown if SAYS[case][0] != SAYS[case][1]}  # by ANSI mode
    assert unknown == UNKNOWN
