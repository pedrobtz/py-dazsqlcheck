"""What is claimed of a job's rows, against its rows.

Random DataFrame jobs are traced. SQLite runs the SQL that the trace made, on random data that
keeps to the contract, and every key and constant that was claimed has to hold there.

The same SQL also runs with a column added for each row that a value is said to come from. Then
the values have to depend on those rows alone, and be there once where that was claimed.
"""

import json
import random
import sqlite3
import subprocess
import sys

import pytest
from test_keys import refuted

from dazsqlcheck.keys import Facts, Key
from dazsqlcheck.plan import Output, _alike

JOBS, DATASETS = 80, 12

# Runs in a process of its own, since tracing replaces pyspark.
TRACE = """
import json, random, sys
from dazsqlcheck import layer
from dazsqlcheck.model import Column, Key, Table

INT = "int"
TABLES = (
    Table("a", (Column("id", INT, False), Column("fk", INT), Column("v", INT)),
          (Key(("id",), True),)),
    Table("b", (Column("id", INT, False), Column("u", INT), Column("w", INT)),
          (Key(("id",), True), Key(("u",), False))),
    Table("c", (Column("x", INT, False), Column("y", INT, False), Column("v", INT)),
          (Key(("x", "y"), True),)),
    Table("d", (Column("p", INT), Column("q", INT))),
)
recorder = layer.Recorder(TABLES, ())
spark = layer.install(recorder)
from pyspark.sql import Window, functions as F
from sqlglot import ErrorLevel, exp
from dazsqlcheck.plan import Row, once


class Job:
    def __init__(self, seed):
        self.choose, self.made, self.steps = random.Random(seed), 0, []
        self.seed = seed

    def name(self):
        self.made += 1
        return f"n{self.seed}_{self.made}"

    def table(self):
        name = self.choose.choice("abcd")
        self.steps.append(name)
        return self.fresh(spark.table(name))

    def fresh(self, frame):
        return frame.select(*[F.col(c).alias(self.name()) for c in frame.columns])

    def some(self, frame, least=1, most=2):
        columns = frame.columns
        return self.choose.sample(columns, min(len(columns), self.choose.randint(least, most)))

    def condition(self, columns):
        a, b = F.col(self.choose.choice(columns)), F.col(self.choose.choice(columns))
        return self.choose.choice([
            lambda: a == 1, lambda: a == b, lambda: a.isNotNull(), lambda: a.isNull(),
            lambda: a > 1, lambda: a.eqNullSafe(b), lambda: (a == 1) & (b == 2),
            lambda: (a == 1) | (b == 1), lambda: ~(a == 1), lambda: a.isin(1, 2),
            lambda: F.lit(1) == a, lambda: a != b, lambda: F.coalesce(a, F.lit(1)) == 1,
        ])()

    def build(self, depth):
        if depth == 0:
            return self.table()
        frame = self.build(depth - 1)
        step = self.choose.choice(STEPS)
        self.steps.append(step)
        return getattr(self, step)(frame)

    def filter(self, frame):
        return frame.filter(self.condition(frame.columns))

    def select(self, frame):
        kept = [F.col(c).alias(self.name()) for c in self.some(frame, 1, 3)]
        a = F.col(self.choose.choice(frame.columns))
        return frame.select(*kept, self.choose.choice([
            a % 2, F.lit(1), F.lit(None).cast("int"), a, F.coalesce(a, F.lit(1)), -a,
        ]).alias(self.name()))

    def join(self, frame):
        other = self.build(self.choose.randint(0, 2))
        how = self.choose.choice(["inner", "left", "right", "full", "left_semi", "left_anti"])
        on = []
        for _ in range(self.choose.choice([1, 1, 2])):
            a, b = F.col(self.choose.choice(frame.columns)), F.col(self.choose.choice(other.columns))
            on.append(a.eqNullSafe(b) if self.choose.random() < 0.25 else a == b)
        if self.choose.random() < 0.4:
            side = self.choose.choice([frame.columns, other.columns, frame.columns + other.columns])
            on.append(self.condition(side))
        self.steps.append(how)
        return frame.join(other, on, how)

    def cross(self, frame):
        return frame.crossJoin(self.table())

    def group(self, frame):
        a = F.col(self.choose.choice(frame.columns))
        by = [F.col(c) for c in self.some(frame, 0, 2)]
        if self.choose.random() < 0.3:
            by.append((a % 2).alias(self.name()))
        made = [F.sum(a).alias(self.name()), F.count(a).alias(self.name())]
        return (frame.groupBy(*by) if by else frame).agg(*made)

    def distinct(self, frame):
        return frame.distinct()

    def without_duplicates(self, frame):
        return frame.dropDuplicates(self.some(frame))

    def first_of_each(self, frame):
        window = Window.partitionBy(*self.some(frame)).orderBy(self.choose.choice(frame.columns))
        function, name = self.choose.choice([F.row_number, F.row_number, F.rank]), self.name()
        frame = frame.withColumn(name, function().over(window))
        return frame.filter(F.col(name) == self.choose.choice([1, 1, 2]))

    def total(self, frame):
        window = Window.partitionBy(*self.some(frame, 0, 2))
        a = F.col(self.choose.choice(frame.columns))
        return frame.withColumn(self.name(), F.sum(a).over(window) + self.choose.choice([a, 1]))

    def first(self, frame):
        return frame.limit(self.choose.choice([1, 1, 2]))

    def union(self, frame):
        other = self.choose.choice([
            frame.filter(self.condition(frame.columns)), frame.select(*reversed(frame.columns)),
        ])
        return frame.union(other)

    def subtract(self, frame):
        other = frame.filter(self.condition(frame.columns))
        return self.choose.choice([frame.subtract, frame.intersect])(other)

    def sql(self, frame):
        name = self.name()
        frame.createOrReplaceTempView(name)
        a, b = (self.choose.choice(frame.columns) for _ in range(2))
        return self.fresh(spark.sql(self.choose.choice([
            f"SELECT s.*, t.x FROM {name} s, c t WHERE s.{a} = t.x AND t.y = 1",
            f"SELECT s.*, t.id FROM {name} s JOIN b t ON s.{a} = t.u",
            f"SELECT s.*, t.id FROM {name} s JOIN b t ON s.{a} <=> t.u",
            f"SELECT {a}, COUNT(*) AS n FROM {name} GROUP BY {a} HAVING COUNT(*) = 1",
            f"SELECT DISTINCT {a} FROM {name} WHERE {b} IS NOT NULL",
            f"SELECT MAX({a}) AS m FROM {name} HAVING COUNT(*) > 1",
            f"SELECT s.{a}, (SELECT MAX(id) FROM a) AS m FROM {name} s",
            f"SELECT {a} FROM {name} UNION SELECT {b} FROM {name}",
        ])))


STEPS = [n for n in vars(Job) if n not in ("name", "table", "fresh", "some", "condition", "build")
         and not n.startswith("_")] + ["join", "join", "filter"]


def sqlite(query):
    query = query.copy()
    for part in query.find_all(exp.Except):
        part.set("distinct", True)  # SQLite has no EXCEPT ALL. subtract() adds a DISTINCT
    return query.sql("sqlite", unsupported_level=ErrorLevel.RAISE)


class NotNamed(Exception):
    pass


def with_rows(query, known):
    # Add the columns that name rows to a query. Gives it, and their names less the first '@'.
    if not isinstance(query, exp.Select):
        if isinstance(query, exp.Union) and not query.args.get("distinct"):
            raise NotNamed  # its rows depend on the column
        return numbered(query), [""]
    if query.args.get("distinct"):
        return numbered(query), [""]
    if query.args.get("group") or query.args.get("having") or any(
        not call.find_ancestor(exp.Window) for c in query.selects for call in c.find_all(exp.AggFunc)
        if call.parent_select is query
    ):
        return named(query, {"group": "ROW_NUMBER() OVER ()"}), ["group"]
    made = {}
    for part in (query.args["from_"], *(query.args.get("joins") or [])):
        if isinstance(part, exp.Join) and part.kind in ("SEMI", "ANTI"):
            continue
        source, inner = part.this, [""]
        name = source.alias_or_name
        if isinstance(source, exp.Subquery):
            changed, inner = with_rows(source.this, known)
            source.set("this", changed)
        elif source.name in known:
            inner = known[source.name]
        else:
            made[name] = f"{name}.rowid"
            continue
        made |= {f"{name}.{i}".rstrip("."): f'{name}."@{i}"' for i in inner}
    return named(query, made), list(made)


def named(query, made):
    for name, value in made.items():
        query.append("expressions", exp.alias_(value, f"@{name}", quoted=True))
    return query


def numbered(query):
    return named(exp.select("*").from_(query.subquery("q")), {"": "ROW_NUMBER() OVER ()"})


def all_with_rows(query, known):
    query, steps = query.copy(), dict(known)
    before = query.args.pop("with_", None)
    for step in before.expressions if before else ():
        changed, steps[step.alias] = with_rows(step.this, steps)
        step.set("this", changed)
    result, names = with_rows(query, steps)
    if before:
        result.set("with_", before)
    return result, names


def claims(relation):
    # For each column the rows behind it, and with which other columns they are there once.
    columns = {o.name: o for o in relation}
    return [
        [o.name, sorted(map(str, o.rows)),
         [by for by in [None, *columns] if once(columns, relation.facts, o.rows, [by])]]
        for o in relation if o.rows and not any("total" in r.path for r in o.rows)
    ]


def plain(columns):
    return sorted(c for c in columns if not isinstance(c, Row))


seen, known = set(), {}
for seed in range(int(sys.argv[1]), int(sys.argv[2])):
    job = Job(seed)
    frame = job.build(job.choose.randint(2, 5))
    relation = recorder.read(frame.expression)
    facts = relation.facts
    query = frame.expression.copy()
    for column, name in zip(query.selects, frame.columns):
        assert column.alias_or_name.lower() == name.lower()
    # SQLite has to be able to read the views too.
    views = {n: sqlite(v.expression) for n, v in spark.temp_views.items() if n not in seen}
    seen |= views.keys()
    try:
        for name in views:
            view, known[name] = all_with_rows(spark.temp_views[name].expression, known)
            views[name] = sqlite(view)
        rows = sqlite(all_with_rows(frame.expression, known)[0])
    except (NotNamed, KeyError):
        rows = None
    print(json.dumps({
        "seed": seed, "steps": job.steps, "sql": sqlite(query), "views": views,
        "spark": query.sql("spark"),  # for compare_spark.py
        "keys": [[plain(k.columns), k.strict] for k in facts.keys if plain(k.columns) == sorted(k.columns, key=str)],
        "required": plain(facts.required), "constant": plain(facts.constant),
        "equal": [plain(group) for group in facts.equal],
        "rows": rows, "claims": claims(relation) if rows else [],
    }))
"""


def rows_refuted(claims, rows):
    """The first claim about where values come from that the rows break, if any."""
    for column, behind, single in claims:
        values, met = {}, {by: set() for by in single}
        for row in rows:
            read = tuple(row[f"@{name}"] for name in behind)
            if None in read:
                continue
            if values.setdefault(read, row[column]) != row[column]:
                return f"{column} is not decided by {behind}"
            for by, seen in met.items():
                if (found := (read, by and row[by])) in seen:
                    return f"{column} is there twice with one value of {by}"
                seen.add(found)
    return None


def dataset(seed):
    """A database whose rows keep to the contract, with NULLs, orphans and few values."""
    choose, database = random.Random(seed), sqlite3.connect(":memory:")
    some = [None, 1, 2, 3]
    ids = [choose.sample(range(1, 6), choose.randint(0, 5)) for _ in range(2)]
    unique = [*choose.sample(range(1, 6), 3), None, None]
    choose.shuffle(unique)
    pairs = [(x, y) for x in (1, 2) for y in (1, 2)]
    tables = [
        ("id, fk, v", [(i, choose.choice(some), choose.choice(some)) for i in ids[0]]),
        ("id, u, w", [(i, unique[n], choose.choice(some)) for n, i in enumerate(ids[1])]),
        ("x, y, v", [(*p, choose.choice(some)) for p in choose.sample(pairs, 3)]),
        ("p, q", [(choose.choice(some), choose.choice(some)) for _ in range(5)]),
    ]
    for number, (columns, rows) in enumerate(tables):
        database.execute(f"CREATE TABLE dazsqlcheck_{number} ({columns})")
        marks = ", ".join("?" * len(columns.split(",")))
        database.executemany(f"INSERT INTO dazsqlcheck_{number} VALUES ({marks})", rows)
    return database


@pytest.fixture(scope="module")
def databases():
    made = [dataset(seed) for seed in range(DATASETS)]
    yield made
    for database in made:
        database.close()


@pytest.mark.parametrize("part", range(4))
def test_what_is_claimed_of_a_job_holds(part, databases):
    arguments = [str(part * JOBS), str((part + 1) * JOBS)]
    done = subprocess.run(
        [sys.executable, "-c", TRACE, *arguments], capture_output=True, text=True, encoding="utf-8"
    )
    assert done.returncode == 0, done.stderr[-3000:]
    claims, rows_seen, sums = 0, 0, 0
    for line in done.stdout.splitlines():
        job = json.loads(line)
        facts = Facts(
            frozenset(Key(frozenset(columns), strict) for columns, strict in job["keys"]),
            frozenset(job["required"]),
            frozenset(map(frozenset, job["equal"])),
            frozenset(job["constant"]),
        )
        claims += len(facts.keys)
        for database in databases:
            for name, query in job["views"].items():
                database.execute(f"CREATE TEMP VIEW {name} AS {query}")
            found = database.execute(job["sql"])
            names = [column[0].lower() for column in found.description]
            rows = [dict(zip(names, row, strict=True)) for row in found]
            if job["rows"]:
                found = database.execute(job["rows"])
                names = [column[0].lower() for column in found.description]
                named = [dict(zip(names, row, strict=True)) for row in found]
                assert len(named) == len(rows)
                broken = rows_refuted(job["claims"], named)
                assert broken is None, f"{job}\n{broken}\n{named}"
                sums += len(job["claims"])
            for name in reversed(job["views"]):
                database.execute(f"DROP VIEW {name}")
            broken = refuted(facts, rows)
            assert broken is None, f"{job}\n{broken}\n{rows}"
            rows_seen += len(rows)
    assert claims > JOBS / 2 and rows_seen > JOBS * DATASETS  # or this shows nothing
    assert sums > JOBS * DATASETS


def test_columns_of_unknown_type_are_not_alike():
    assert not _alike(Output("a"), Output("b"))
    assert _alike(Output("a", None, "int"), Output("b", None, "bigint"))
