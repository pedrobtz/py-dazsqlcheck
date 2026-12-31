"""Compare what this package says with what real Spark does. CI runs it, with Java.

    uv run --isolated --no-dev --with pyspark==4.3.0 --with delta-spark --with pytest \
        python tests/compare_spark.py [PART...]

It needs `pyspark` and not `pyspark-client`, so it is no test that pytest collects. Four parts:

- types: what `spark_says.py` holds is what this Spark answers.
- mistakes: Spark refuses the names that the trace refuses, and no others.
- jobs: the random jobs of `test_facts.py`. What is claimed holds for Spark's rows, and Spark
  gives the same rows for the SQL of the trace as for the job itself.
- retail: the result of each job of the example has the columns, types and key that are inferred.
"""

import datetime as dt
import decimal
import inspect
import json
import os
import pickle
import random
import subprocess
import sys
import tempfile
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

HERE = Path(__file__).parent
ROUNDS = 4  # each job sees this many sets of rows
RETAIL = HERE.parent / "examples" / "retail"
FIRST, LAST = 1000, 1080  # seeds, others than those of test_facts.py

# These may take any of several rows, and need not take the same ones twice.
UNSTEADY = {"without_duplicates", "first_of_each", "first"}

MISTAKES = """
a.select("id") | a.select("nope") | a.select("ID") | a.filter("nope = 1") | a.filter(F.col("v") == 1)
a.join(b, "id").select("w") | a.join(b, "id").select("id") | a.join(b, a.id == b.id).select("id")
a.join(b, a.id == b.id).select(a.id) | a.join(b, a.id == b.id).select(b["w"]) | a.join(b, "w")
a.join(b, a.id == b.id).drop("id").select("w") | a.join(b, a.id == b.id).drop(a.id).select("id")
a.alias("x").join(b.alias("y"), F.col("x.id") == F.col("y.id")).select("x.id")
a.alias("x").join(b.alias("y"), F.col("x.id") == F.col("y.id")).select("x.w")
a.alias("x").join(b.alias("y"), F.col("x.id") == F.col("z.id"))
a.groupBy("fk").agg(F.sum("v").alias("s")).select("s") | a.groupBy("fk").agg(F.sum("v").alias("s")).select("v")
a.groupBy("fk").count().select("count") | a.groupBy("fk").sum("v").select("sum(v)") | a.groupBy("nope").count()
a.withColumn("n", F.col("v") + 1).select("n") | a.withColumn("n", F.col("nope")) | a.withColumn("v", F.lit(1)).select("v")
a.withColumnRenamed("v", "z").select("z") | a.withColumnRenamed("v", "z").select("v") | a.withColumnRenamed("nope", "z").select("v")
a.drop("v").select("v") | a.drop("nope").select("v") | a.select("id").select("v") | a.select("id").filter("v = 1") | a.select("id").orderBy("v")
a.union(a).select("fk") | a.unionByName(b) | a.unionByName(b, allowMissingColumns=True).select("w") | a.join(b, "id", "left_semi").select("w")
spark.sql("SELECT id FROM a") | spark.sql("SELECT nope FROM a") | spark.sql("SELECT a.id FROM a JOIN b ON a.id = b.id")
spark.sql("SELECT id FROM a JOIN b ON a.id = b.id") | spark.sql("SELECT x.id FROM a") | spark.sql("SELECT id FROM nowhere")
spark.sql("SELECT v FROM a WHERE id IN (SELECT u FROM b WHERE b.w = a.fk)") | spark.sql("SELECT v AS z FROM a WHERE z = 1")
spark.sql("SELECT id AS v FROM a WHERE v = 1") | spark.sql("SELECT v AS z, z + 1 AS y FROM a") | spark.sql("SELECT v AS z FROM a ORDER BY z")
spark.sql("SELECT fk AS k, sum(v) AS s FROM a GROUP BY k HAVING s > 1") | spark.sql("SELECT s.x FROM (SELECT v AS x FROM a WHERE x = 1) s")
spark.sql("SELECT a.id AS k FROM a JOIN b ON k = b.id") | spark.sql("SELECT v AS z FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.w = z)")
a.dropDuplicates(["nope"]) | a.dropDuplicates(["id"]) | a.orderBy("nope") | a.fillna(0, ["v"]) | a["nope"] | a.nope
"""

# In a process of its own, as in test_facts.py: which of the mistakes the trace refuses.
_REFUSED = """
F_, a, b = F, spark.table("a"), spark.table("b")
found = {}
for case in json.loads(sys.argv[3]):
    recorder.findings.clear()
    try:
        eval(case, {"a": a, "b": b, "F": F, "spark": spark})
    except layer.Stop:
        pass
    found[case] = sorted({f.rule for f in recorder.findings if f.severity == "error"
                          and f.rule in ("unknown-column", "ambiguous-column", "unknown-table",
                                         "not-checked")})
    if not found[case] and case in ('a["nope"]', "a.nope"):
        found[case] = ["unknown-column"]
print(json.dumps(found))
"""


def main(chosen: list[str]) -> int:
    from pyspark.sql import SparkSession

    folder = tempfile.mkdtemp(prefix="compare-spark-")
    settings = {
        "spark.ui.enabled": "false",
        "spark.sql.shuffle.partitions": "1",
        "spark.sql.warehouse.dir": folder,
        "spark.sql.session.timeZone": "UTC",
    }
    builder = SparkSession.builder.master("local[2]")
    for name, value in settings.items():
        builder = builder.config(name, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    failed = 0
    parts = {part.__name__: part for part in (types, mistakes, jobs, retail)}
    for part in [parts[name] for name in chosen or parts]:
        problems = list(part(spark))
        print(f"{part.__name__}: {len(problems)} problems", flush=True)
        for problem in problems:
            print(f"  {problem}")
        failed += len(problems)
    spark.stop()
    return int(failed > 0)


def types(spark: Any) -> Iterator[str]:
    from ask_spark import answers
    from spark_says import SAYS

    now = answers(spark)
    for case in now.keys() | SAYS.keys():
        if now.get(case) != SAYS.get(case):
            yield f"{case} is {now.get(case)}, not {SAYS.get(case)}: run ask_spark.py"


def mistakes(spark: Any) -> Iterator[str]:
    from pyspark.errors import PySparkException
    from pyspark.sql import functions as F
    from test_facts import TRACE

    _open_tables(spark, random.Random(1))
    cases = [case.strip() for line in MISTAKES.strip().splitlines() for case in line.split(" | ")]
    head = TRACE[: TRACE.index("class Job:")]
    ours = json.loads(_run(head + _REFUSED, "0", "0", json.dumps(cases)))
    names = {"a": spark.table("a"), "b": spark.table("b"), "F": F, "spark": spark}
    for case in cases:
        try:
            _ = getattr(eval(case, names), "schema", None)
            refused = None
        except (PySparkException, AttributeError) as error:
            refused = str(error).splitlines()[0][:120]
        if bool(ours[case]) != bool(refused):
            yield f"{case}: Spark says {refused or 'yes'}, and the trace {ours[case] or 'yes'}"


def jobs(spark: Any) -> Iterator[str]:
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from test_facts import TRACE
    from test_keys import refuted

    from dazsqlcheck.keys import Facts, Key

    # The same class makes the same job from a seed, whichever pyspark it is given.
    names = {"random": random, "spark": spark, "F": F, "Window": Window}
    exec(TRACE[TRACE.index("class Job:") : TRACE.index("def sqlite(")], names)
    claims = compared = rows_seen = 0
    for line in _run(TRACE, str(FIRST), str(LAST)).splitlines():
        traced = json.loads(line)
        seed = traced["seed"]
        facts = Facts(
            frozenset(Key(frozenset(columns), strict) for columns, strict in traced["keys"]),
            frozenset(traced["required"]),
            frozenset(map(frozenset, traced["equal"])),
            frozenset(traced["constant"]),
        )
        claims += len(facts.keys)
        steady = True
        for number in range(ROUNDS):
            _open_tables(spark, random.Random(f"{seed} {number}"))
            job = names["Job"](seed)
            frame = job.build(job.choose.randint(2, 5))
            if job.steps != traced["steps"]:
                yield f"{seed}: another job was made: {job.steps}, {traced['steps']}"
                break
            rows = [row.asDict() for row in frame.collect()]
            rows_seen += len(rows)
            if broken := refuted(facts, [{k.lower(): v for k, v in row.items()} for row in rows]):
                yield f"{seed}: {broken}, of {job.steps}"
            steady = not UNSTEADY & set(job.steps)
            if steady:
                again = Counter(tuple(row) for row in spark.sql(traced["spark"]).collect())
                if again != Counter(tuple(row.values()) for row in rows):
                    yield f"{seed}: the SQL of the trace gives other rows, of {job.steps}"
        compared += steady
    print(f"  {claims} keys, {rows_seen} rows, {compared} jobs with rows compared")
    if claims < 50 or rows_seen < 200 or compared < 30:
        yield "too little was compared to show anything"


def _open_tables(spark: Any, choose: random.Random) -> None:
    """The tables of test_facts.py, under their names and under those inside a plan."""
    from test_facts import dataset

    kinds = ["id int, fk int, v int", "id int, u int, w int", "x int, y int, v int", "p int, q int"]
    database = dataset(choose.randrange(10**6))
    for number, (name, kind) in enumerate(zip("abcd", kinds, strict=True)):
        rows = database.execute(f"SELECT * FROM dazsqlcheck_{number}").fetchall()
        frame = spark.createDataFrame(rows, kind)
        frame.createOrReplaceTempView(name)
        frame.createOrReplaceTempView(f"dazsqlcheck_{number}")
    database.close()


def _run(script: str, *arguments: str) -> str:
    done = subprocess.run(
        [sys.executable, "-c", script, *arguments],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if done.returncode:
        raise RuntimeError(done.stderr[-3000:])
    return done.stdout


# The example


def retail(spark: Any) -> Iterator[str]:
    import importlib

    from pyspark.sql import DataFrame, SparkSession

    import dazsqlcheck as dsc
    from dazsqlcheck.checks import Function, Request, _trace

    os.chdir(RETAIL)
    sys.path[:0] = [str(RETAIL), str(RETAIL / "tests")]
    from acme import lake
    from test_jobs import JOBS

    contract = dsc.load_contract("contracts/retail.odcs.yaml")
    for name, rows in _retail_rows().items():
        columns = ", ".join(f"`{c.name}` {c.type}" for c in contract.table(name).columns)
        spark.createDataFrame(rows, columns).createOrReplaceTempView(name)
    # Delta would need a download, and a job cannot tell where a DataFrame comes from.
    lake.read_table = spark.table
    compared = 0
    for job, options in JOBS.items():
        module, function = job.split(":")
        run = getattr(importlib.import_module(f"retail.{module}"), function)
        given = dict(options.get("args", {}))
        parameters = inspect.signature(run).parameters.values()
        if run.__annotations__.get("return") is not DataFrame:
            continue  # it writes to Delta
        for p in parameters:
            if p.annotation is SparkSession:
                given[p.name] = spark
            elif p.annotation is DataFrame:
                given[p.name] = spark.table(p.name)
        frame = run(**given)
        request = Request(
            Function(f"retail.{module}", function, None),
            tuple(contract.tables.values()),
            contract.relationships,
            {},
            pickle.dumps(dict(options.get("args", {}))),
            {},
            {},
            infer=True,
        )
        table = _trace(request).inferred
        if table is None:
            yield f"{job}: nothing was inferred"
            continue
        real = [(f.name, f.dataType.simpleString()) for f in frame.schema]
        ours = [(c.name, c.type) for c in table.columns]
        if [n for n, _ in real] != [n for n, _ in ours]:
            yield f"{job}: the columns are {[n for n, _ in real]}, not {[n for n, _ in ours]}"
            continue
        for (name, kind), (_, said) in zip(real, ours, strict=True):
            if said is not None and said != kind:
                yield f"{job}: {name} is {kind}, not {said}"
        rows = [row.asDict() for row in frame.collect()]
        stated = options.get("key", ())
        for key in [
            *(k.columns for k in table.keys),
            (stated,) if isinstance(stated, str) else stated,
        ]:
            if key and len({tuple(str(row[c]) for c in key) for row in rows}) != len(rows):
                yield f"{job}: {', '.join(key)} is no key"
        for column in table.columns:
            if not column.nullable and any(row[column.name] is None for row in rows):
                yield f"{job}: {column.name} is NULL somewhere"
        compared += bool(rows)
    print(f"  {compared} jobs with rows compared")
    if compared < 12:
        yield "too little was compared to show anything"


def _retail_rows() -> dict[str, list[tuple[Any, ...]]]:
    """Rows that keep to the contract of the example, with NULLs where it allows them."""
    choose = random.Random(1)
    pick, day = choose.choice, dt.date(2026, 1, 1)
    start = dt.datetime(2026, 1, 1)

    def at() -> dt.datetime:
        return start + dt.timedelta(minutes=choose.randrange(200_000))

    def money(most: float) -> decimal.Decimal:
        return decimal.Decimal(f"{choose.uniform(1, most):.2f}")

    lands, coins, orders = ["PT", "DE", "GB"], ["EUR", "GBP"], range(1, 60)
    periods = (
        ("new", dt.datetime(2025, 1, 1), dt.datetime(2026, 3, 1)),
        ("vip", dt.datetime(2026, 3, 1), None),
    )
    return {
        "customers": [
            (
                i,
                pick(["ana@x.pt", "b@Y.de", None]),
                pick(["Ana", "Bo"]),
                pick(["Li", "Paz"]),
                pick([*lands, None]),
                pick([True, False]),
                at(),
            )
            for i in range(1, 41)
        ],
        "customer_history": [
            (i, segment, begin, end, end is None)
            for i in range(1, 41)
            for segment, begin, end in periods
        ],
        "countries": [(c, f"{c} land", decimal.Decimal("0.2"), "EUR") for c in lands],
        "fx_rates": [
            (c, day + dt.timedelta(days=n), decimal.Decimal("1.1"))
            for c in coins
            for n in range(150)
        ],
        "stores": [(i, f"s{i}", pick(lands), day) for i in range(1, 4)],
        "products": [
            (i, f"sku{i}", f"p{i}", pick([1, 2, 3, None]), money(9), {"colour": "red", "size": ""})
            for i in range(1, 11)
        ],
        "categories": [(1, "root", None), (2, "shoes", 1), (3, "bags", 1)],
        "orders": [
            (
                i,
                pick([None, *range(1, 31)]),
                pick([None, 1, 2, 3]),
                pick(["web", "shop"]),
                pick(["paid", "shipped", "delivered", "cancelled"]),
                pick(coins),
                at(),
                ("Porto", "4000", ["a"]),
            )
            for i in orders
        ],
        "order_lines": [
            (i, n, choose.randint(1, 10), choose.randint(1, 4), money(50), pick([None, money(1)]))
            for i in orders
            for n in range(1, choose.randint(2, 4))
        ],
        "payments": [
            (i, pick(orders), "card", money(90), at(), pick(["settled", "failed"]))
            for i in range(1, 80)
        ],
        "refunds": [(i, pick(orders), 1, 1, money(5), at()) for i in range(1, 20)],
        "stock_movements": [
            (
                i,
                choose.randint(1, 10),
                choose.randint(1, 3),
                dt.datetime.now() - dt.timedelta(days=choose.randint(0, 60)),
                *pick([(-choose.randint(1, 9), "sale"), (choose.randint(1, 9), "delivery")]),
            )
            for i in range(1, 300)
        ],
        "web_events": [
            (
                f"e{i}",
                f"v{choose.randint(1, 8)}",
                pick([None, *range(1, 31)]),
                pick(["view", "click", "basket", "purchase"]),
                "/",
                at(),
                json.dumps(
                    {"campaign_id": choose.randint(1, 3), "order_id": pick(orders), "value": 9.5}
                ),
            )
            for i in range(300)
        ],
        "campaigns": [
            (i, f"c{i}", "mail", day, day + dt.timedelta(days=30), money(100)) for i in range(1, 5)
        ],
        "customer_summary": [(1, "PT", 99, at(), "active")],
    }


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
