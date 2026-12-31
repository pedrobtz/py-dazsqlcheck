"""Ask Spark for the types of many expressions, and write its answers to `spark_says.py`.

Run it by hand, with Java, when a case is added: `python tests/ask_spark.py`, in an environment
that has `pyspark` and not `pyspark-client`. The tests only read the answers.
"""

import sys
from itertools import product
from pathlib import Path

COLUMNS = {
    "yes": "boolean",
    "tiny": "tinyint",
    "small": "smallint",
    "i": "int",
    "big": "bigint",
    "f": "float",
    "d": "double",
    "p5": "decimal(5,2)",
    "p18": "decimal(18,2)",
    "p38": "decimal(38,10)",
    "s": "string",
    "day": "date",
    "at": "timestamp",
    "ints": "array<int>",
    "names": "array<string>",
    "m": "map<string,int>",
    "st": "struct<x:int,y:string>",
    "sts": "array<struct<x:int,y:string>>",
    "raw": "binary",
}
_NUMBERS = ["tiny", "i", "big", "f", "d", "p5", "p18", "p38"]
_ALL = ["yes", *_NUMBERS, "s", "day", "at", "ints", "st"]

PLAIN = """
F.lit(1) | F.lit(3000000000) | F.lit(1.5) | F.lit("a") | F.lit(True) | F.lit(None)
F.expr("1.5") | F.expr("1e3") | F.expr("-1") | F.expr("NULL") | F.expr("DATE '2026-01-01'")
-F.col("i") | -F.col("p18") | ~F.col("yes") | F.col("i") * 2 | F.col("p18") * 2 | 1 - F.col("p5")
F.col("p18") * F.lit(100) | F.col("p18") * 1.5 | F.col("p18") / 100 | F.expr("p18 * 1.19") | F.col("i") + 1.5
F.col("p18") * -1 | F.expr("p18 * -1") | F.col("p18") * -F.lit(1) | F.expr("p18 + 10") | F.expr("p18 * 007")
F.col("d") + F.col("s") | F.expr("s * d") | F.expr("d % s") | F.expr("d + 1.5") | F.expr("coalesce(p38, CAST(s AS DECIMAL(38,0)))")
F.expr("i DIV 2") | F.expr("p18 DIV 2") | F.expr("i + s") | F.expr("p18 * s") | F.expr("s / 2")
(F.col("p18") * F.col("i") - F.coalesce(F.col("p5"), F.lit(0))) | (F.col("p18") + F.col("p18") + F.col("p18"))
F.col("i") > 1 | F.col("s") == "a" | F.col("s").isNull() | F.col("s").isNotNull() | F.col("s").isin("a", "b")
(F.col("i") > 1) & F.col("yes") | F.col("s").like("a%") | F.col("s").rlike("a") | F.col("i").between(1, 2)
F.col("s").startswith("a") | F.col("s").contains("a") | F.col("i").eqNullSafe(1) | F.expr("s ILIKE 'a'")
F.col("s").cast("int") | F.col("i").cast("decimal(10,2)") | F.col("i").cast("string") | F.col("s").cast("timestamp")
F.expr("CAST(s AS DATE)") | F.expr("CAST(NULL AS INT)") | F.expr("TRY_CAST(s AS INT)") | F.expr("s::bigint") | F.col("i").cast("long") | F.col("i").cast("decimal")
F.expr("int(s)") | F.expr("string(i)") | F.expr("double(s)") | F.expr("date(s)")
F.sum("i").over(W) | F.row_number().over(O) | F.rank().over(O) | F.dense_rank().over(O) | F.percent_rank().over(O)
F.cume_dist().over(O) | F.ntile(4).over(O) | F.lag("p18").over(O) | F.lead("s", 1).over(O) | F.lag("i", 1, 0).over(O) | F.first("p18").over(O)
F.nth_value("s", 2).over(O) | F.avg("p18").over(W) | F.count("*").over(W) | F.max("day").over(W)
F.count("*") | F.count("s") | F.countDistinct("s") | F.approx_count_distinct("s") | F.sum_distinct("p18") | F.count_if(F.col("yes"))
F.expr("sum(p18) FILTER (WHERE i > 1)") | F.expr("count(DISTINCT s)") | F.expr("count(1)") | F.sum(F.lit(1)) | F.sum(F.col("p18") * F.col("i"))
F.sum(F.when(F.col("i") > 1, 1).otherwise(0)) | F.sum("p18") / F.count("*") | F.sum("p18") / F.sum("i") | F.sum("p5") - F.sum("p18")
F.round(F.sum("p18") / F.sum("i"), 2) | F.sum("i") / F.count("*") | F.sum(F.when(F.col("yes"), F.col("p18")))
F.collect_list("i") | F.collect_set("s") | F.collect_list(F.struct("i", "s")) | F.max_by("s", "i") | F.min_by("p18", "i")
F.bool_and("yes") | F.bool_or("yes") | F.expr("any(yes)") | F.expr("every(yes)") | F.expr("percentile(i, 0.5)") | F.expr("percentile(i, array(0.5))") | F.percentile_approx("i", 0.5)
F.stddev("i") | F.stddev_pop("p18") | F.variance("i") | F.var_pop("i") | F.corr("i", "d") | F.covar_pop("i", "d") | F.skewness("i") | F.kurtosis("i") | F.median("i")
F.expr("try_sum(i)") | F.expr("try_sum(p18)") | F.expr("try_avg(i)") | F.expr("try_divide(i, 2)") | F.expr("listagg(s)")
F.when(F.col("i") > 1, F.col("i")) | F.when(F.col("i") > 1, F.lit(None)).otherwise(F.col("p18")) | F.when(F.col("yes"), "a").otherwise("b")
F.when(F.col("yes"), 1).when(F.col("i") > 1, F.col("big")).otherwise(F.col("p5")) | F.expr("if(yes, i, big)") | F.expr("if(yes, p5, 0)")
F.expr("CASE i WHEN 1 THEN 'a' ELSE 'b' END") | F.expr("nullif(i, 0)") | F.nullif("p18", "p5") | F.expr("nvl(p18, 0)") | F.expr("ifnull(s, '')") | F.expr("nvl2(s, i, big)")
F.coalesce("p18", F.lit(0)) | F.coalesce("p5", F.lit(1000)) | F.coalesce("i", F.lit(0)) | F.coalesce("d", F.lit(0)) | F.coalesce("s", F.lit("")) | F.coalesce("p18", F.lit(0.0)) | F.coalesce(F.lit(None), "i")
F.greatest("i", "big") | F.least("p5", "p18") | F.greatest("day", "at")
F.upper("s") | F.lower("s") | F.trim("s") | F.ltrim("s") | F.rtrim("s") | F.concat("s", "s") | F.concat("s", "i") | F.concat_ws("-", "s", "s") | F.initcap("s") | F.reverse("s")
F.substring("s", 1, 2) | F.col("s").substr(1, 2) | F.expr("left(s, 2)") | F.expr("right(s, 2)") | F.expr("s || 'a'") | F.lpad("s", 5, "0") | F.rpad("s", 5, "0") | F.repeat("s", 2)
F.regexp_replace("s", "a", "b") | F.regexp_extract("s", "(a)", 1) | F.expr("replace(s, 'a', 'b')") | F.translate("s", "a", "b") | F.split("s", ",") | F.split("s", ",")[0] | F.split_part("s", F.lit(","), F.lit(1))
F.length("s") | F.instr("s", "a") | F.locate("a", "s") | F.ascii("s") | F.md5("s") | F.sha1("s") | F.sha2("s", 256) | F.hash("s") | F.xxhash64("s") | F.crc32("s") | F.base64("s") | F.hex("i") | F.format_number("p18", 2) | F.format_string("%s", "s") | F.levenshtein("s", "s") | F.soundex("s")
F.to_date("s") | F.to_date("at") | F.to_date("s", "yyyy") | F.to_timestamp("s") | F.to_timestamp("s", "yyyy") | F.current_date() | F.current_timestamp() | F.expr("now()") | F.expr("current_date")
F.year("day") | F.month("day") | F.dayofmonth("day") | F.quarter("day") | F.weekofyear("day") | F.dayofweek("day") | F.dayofyear("day") | F.hour("at") | F.minute("at") | F.second("at") | F.expr("extract(YEAR FROM day)") | F.expr("weekday(day)")
F.date_add("day", 1) | F.date_sub("day", 1) | F.datediff("day", "day") | F.add_months("day", 1) | F.months_between("day", "day") | F.last_day("day") | F.next_day("day", "Mon") | F.trunc("day", "month") | F.date_trunc("month", "at") | F.date_trunc("month", "day")
F.date_format("day", "yyyy") | F.unix_timestamp("at") | F.unix_timestamp() | F.from_unixtime("big") | F.expr("day + INTERVAL 1 DAY") | F.expr("at + INTERVAL 1 DAY") | F.expr("day + 1") | F.expr("day + INTERVAL 1 HOUR") | F.expr("day + INTERVAL 2 MONTHS") | F.expr("day - INTERVAL 1 YEAR") | F.expr("day - day") | F.expr("at - INTERVAL 1 HOUR") | F.make_date("i", "i", "i") | F.from_utc_timestamp("at", "UTC") | F.to_utc_timestamp("at", "UTC")
F.round("p18", 1) | F.round("p18") | F.round("p18", 3) | F.round("d", 2) | F.round("i", 2) | F.round("p5", 2) | F.round("p38", 2) | F.round("f", 1) | F.bround("p18", 1) | F.expr("round(p18, -1)")
F.ceil("p18") | F.floor("p18") | F.ceil("d") | F.floor("d") | F.ceil("i") | F.floor("p5") | F.floor("p38") | F.floor("f") | F.floor("tiny")
F.abs("i") | F.abs("p18") | F.abs("d") | F.sqrt("i") | F.pow("i", F.lit(2)) | F.exp("i") | F.log("i") | F.log10("i") | F.log2("i") | F.ln("d") | F.sin("d") | F.signum("i") | F.expr("sign(p18)") | F.expr("mod(i, 2)") | F.pmod("i", F.lit(2)) | F.rand() | F.randn() | F.cbrt("i") | F.degrees("d")
F.size("ints") | F.expr("cardinality(ints)") | F.array("i", "i") | F.array(F.lit("a")) | F.array("i", "big") | F.array_contains("ints", 1) | F.element_at("ints", 1) | F.element_at("m", "a") | F.col("ints")[0] | F.col("m")["a"] | F.array_distinct("ints") | F.sort_array("names") | F.array_join("names", ",") | F.array_max("ints") | F.array_min("ints") | F.slice("ints", 1, 2) | F.array_union("ints", "ints") | F.flatten(F.array("ints", "ints")) | F.concat("ints", "ints") | F.array_size("ints") | F.sequence("i", "i")
F.map_keys("m") | F.map_values("m") | F.create_map("s", "i") | F.struct("i", "s") | F.named_struct(F.lit("a"), "i") | F.col("st.x") | F.col("st")["y"] | F.col("st").getField("x") | F.col("sts.x") | F.col("sts")[0]["y"] | F.to_json("st") | F.get_json_object("s", "$.a") | F.from_json("s", "a INT, b STRING") | F.from_json("s", "a INT, b STRING")["a"] | F.transform("ints", lambda x: x + 1) | F.filter("ints", lambda x: x > 1) | F.exists("ints", lambda x: x > 1) | F.aggregate("ints", F.lit(0), lambda a, x: a + x)
F.explode("ints") | F.explode("names") | F.explode("sts") | F.explode_outer("ints") | F.explode(F.split("s", ",")) | F.expr("explode(sequence(1, 3))")
F.monotonically_increasing_id() | F.expr("uuid()") | F.input_file_name() | F.spark_partition_id() | F.isnan("d") | F.expr("isnull(s)") | F.expr("current_user()") | F.typeof("i") | F.nanvl("d", "d") | F.unhex("s") | F.encode("s", "utf-8") | F.decode("raw", "utf-8") | F.greatest("s", "s")
F.bitwise_not("i") | F.expr("i & big") | F.shiftleft("i", 1) | F.shiftleft("big", 1) | F.bit_and("i") | F.bit_or("big") | F.grouping_id()
"""


def cases() -> list[str]:
    """Every expression, as Python code."""
    made = [case.strip() for line in PLAIN.strip().splitlines() for case in line.split(" | ")]
    for a, sign, b in product(_NUMBERS, "+-*/%", _NUMBERS):
        made.append(f'F.col("{a}") {sign} F.col("{b}")')
    for a, b in product(_ALL, _ALL):
        made.append(f'F.coalesce("{a}", "{b}")')
        made.append(f'union("{a}", "{b}")')
    for name, column in product(("sum", "avg", "min", "max", "first", "last", "any_value"), _ALL):
        made.append(f'F.{name}("{column}")')
    return list(dict.fromkeys(made))


def _ask(spark, functions, window) -> dict[str, str | None]:
    """The type of each case, or None if Spark refuses it."""
    table = spark.createDataFrame([], ", ".join(f"{n} {t}" for n, t in COLUMNS.items()))
    whole = window.partitionBy("s")
    names = {
        "F": functions,
        "W": whole,
        "O": whole.orderBy("i"),
        "union": lambda a, b: table.select(a).unionAll(table.select(b)),
    }
    answers: dict[str, str | None] = {}
    for case in cases():
        try:
            found = eval(case, names)
            frame = found if case.startswith("union(") else table.select(found)
            answers[case] = frame.schema[0].dataType.simpleString()
        except Exception as error:
            print(f"refused: {case}: {str(error).splitlines()[0][:100]}", file=sys.stderr)
            answers[case] = None
    return answers


def answers(spark) -> dict[str, tuple[str | None, str | None]]:
    """The type of each case, with ANSI mode and without."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    both = []
    for ansi in ("true", "false"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        both.append(_ask(spark, F, Window))
    spark.conf.set("spark.sql.ansi.enabled", "true")
    return {case: (answer, both[1][case]) for case, answer in both[0].items()}


def main() -> None:
    from pyspark import __version__
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
    spark = spark.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    lines = [
        f'"""What Spark {__version__} answers `ask_spark.py`, which writes this file.',
        "",
        "The type of each expression, with ANSI mode and without. None: Spark refuses it.",
        '"""',
        "",
        "# fmt: off",
        "SAYS = {",
        *(f"    {case!r}: {answer!r}," for case, answer in answers(spark).items()),
        "}",
        "",
    ]
    Path(__file__).with_name("spark_says.py").write_text("\n".join(lines), encoding="utf-8")


if __name__ == "__main__":
    main()
