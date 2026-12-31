"""The type that Spark gives an expression, from the types of its parts.

SQLGlot and DuckDB have other rules, above all for decimals. Whatever is not here is None, which
means not known, and so is what depends on ANSI mode, such as text added to a number. What Spark
itself answers is in `tests/spark_says.py`.
"""

import re
from collections.abc import Callable, Iterable

from sqlglot import exp

from dazsqlcheck.types import field_name, normalise

PYTHON_FLOAT = "dazsqlcheck_float"  # marks a number that was a float in Python
Typed = Callable[[exp.Expression], str | None]  # the type of a part

_DIGITS = {"tinyint": 3, "smallint": 5, "int": 10, "bigint": 20}  # as decimals
_WIDTH = list(_DIGITS)
_FLOATS = ("float", "double")
_DECIMAL = re.compile(r"decimal\((\d+),(\d+)\)")
_DATE_UNITS = ("DAY", "DAYS", "WEEK", "WEEKS", "MONTH", "MONTHS", "YEAR", "YEARS")

_ALWAYS = {
    "boolean": (
        exp.Predicate, exp.Not, exp.And, exp.Or, exp.Boolean, exp.RegexpLike, exp.StartsWith,
        exp.EndsWith, exp.Contains, exp.ArrayContains, exp.LogicalAnd, exp.LogicalOr, exp.IsNan,
    ),
    "bigint": (exp.Count, exp.CountIf, exp.ApproxDistinct, exp.IntDiv),
    "int": (
        exp.RowNumber, exp.Rank, exp.DenseRank, exp.Ntile, exp.Length, exp.StrPosition,
        exp.Levenshtein, exp.Year, exp.Month, exp.DayOfMonth, exp.WeekOfYear, exp.DayOfWeek,
        exp.DayOfYear, exp.Hour, exp.Minute, exp.Second, exp.DateDiff, exp.ArraySize,
        exp.Cardinality,
    ),
    "double": (
        exp.PercentRank, exp.CumeDist, exp.Stddev, exp.StddevPop, exp.StddevSamp, exp.Variance,
        exp.VariancePop, exp.Corr, exp.CovarPop, exp.CovarSamp, exp.Skewness, exp.Kurtosis,
        exp.Sqrt, exp.Pow, exp.Exp, exp.Ln, exp.Log, exp.Sin, exp.Cos, exp.Tan, exp.Sign, exp.Cbrt,
        exp.Rand, exp.Randn, exp.MonthsBetween, exp.Median, exp.Degrees, exp.Radians,
    ),
    "string": (
        exp.Upper, exp.Lower, exp.Trim, exp.ConcatWs, exp.Initcap, exp.RegexpReplace,
        exp.RegexpExtract, exp.Replace, exp.Translate, exp.SplitPart, exp.MD5, exp.SHA, exp.SHA2,
        exp.ToBase64, exp.Hex, exp.Soundex, exp.TimeToStr, exp.UnixToStr, exp.JSONFormat,
        exp.JSONExtract, exp.ArrayToString, exp.Uuid, exp.CurrentUser, exp.Repeat,
        exp.GroupConcat, exp.Typeof, exp.Decode,
    ),
    "date": (exp.TsOrDsToDate, exp.CurrentDate, exp.LastDay, exp.NextDay),
    "timestamp": (exp.CurrentTimestamp, exp.StrToTime, exp.AtTimeZone, exp.FromTimeZone),
    "array<string>": (exp.RegexpSplit,),
    "binary": (exp.Unhex, exp.Encode),
}  # fmt: skip
# Functions that SQLGlot does not know, or SQLFrame writes as unknown.
_BY_NAME = {
    "boolean": ("every", "some", "exists", "isnull", "isnotnull"),
    "bigint": ("xxhash64", "crc32", "monotonically_increasing_id"),
    "int": (
        "row_number",
        "rank",
        "dense_rank",
        "ntile",
        "ascii",
        "hash",
        "quarter",
        "weekday",
        "spark_partition_id",
    ),
    "double": ("percent_rank", "cume_dist", "nanvl"),
    "string": ("ltrim", "rtrim", "format_number", "format_string"),
    "date": ("make_date",),
    "timestamp": ("now",),
}
_NAMED = {name: kind for kind, names in _BY_NAME.items() for name in names}
# The type of the first argument.
_SAME = (
    exp.Paren, exp.Neg, exp.Abs, exp.Min, exp.Max, exp.First, exp.Last, exp.AnyValue, exp.ArgMax,
    exp.ArgMin, exp.Nullif, exp.Filter, exp.IgnoreNulls, exp.RespectNulls, exp.FirstValue,
    exp.LastValue, exp.NthValue, exp.ArrayDistinct, exp.ArraySlice, exp.ArrayFilter,
    exp.BitwiseNot, exp.BitwiseAndAgg, exp.BitwiseOrAgg, exp.BitwiseXorAgg, exp.BitwiseLeftShift,
    exp.BitwiseRightShift,
)  # fmt: skip
_SAME_NAMES = ("sort_array", "first_value", "last_value", "nth_value", "array_sort")
_TEXT = (exp.Substring, exp.Left, exp.Right, exp.Pad, exp.Reverse, exp.DPipe)  # or binary, a list


def result_type(value: exp.Expression, typed: Typed) -> str | None:
    """The type of a value that is no column, or None."""
    if isinstance(value, exp.Literal):
        return _literal(value)
    if isinstance(value, exp.Window | exp.Alias):
        return typed(value.this)
    if isinstance(value, exp.Cast):  # TRY_CAST too
        return normalise(value.to.sql("spark"))
    if isinstance(value, exp.Anonymous):
        return _by_name(value, typed)
    if isinstance(value, _SAME):
        return typed(value.this)
    if isinstance(value, exp.Distinct):
        return typed(value.expressions[0]) if len(value.expressions) == 1 else None
    if isinstance(value, exp.Add | exp.Sub | exp.Mul | exp.Div | exp.Mod):
        return _arithmetic(value, typed)
    if isinstance(value, exp.Sum):
        return _sum(typed(value.this))
    if isinstance(value, exp.Avg):
        return _average(typed(value.this))
    if isinstance(value, exp.Round):
        return _round(typed(value.this), value.args.get("decimals"))
    if isinstance(value, exp.Ceil | exp.Floor):
        return _whole(typed(value.this)) if value.args.get("decimals") is None else None
    if isinstance(value, exp.Coalesce | exp.Greatest | exp.Least):
        return _common([value.this, *value.expressions], typed)
    if isinstance(value, exp.Case):
        branches = [branch.args.get("true") for branch in value.args["ifs"]]
        return _common([*branches, value.args.get("default")], typed)
    if isinstance(value, exp.If | exp.Nvl2):
        return _common([value.args.get("true"), value.args.get("false")], typed)
    if isinstance(value, exp.Lag | exp.Lead):
        return _common([value.this, value.args.get("default")], typed)
    if isinstance(value, exp.Extract):
        return "int" if value.name.upper() in ("YEAR", "MONTH", "DAY", "HOUR", "MINUTE") else None
    if isinstance(value, exp.Concat):
        return _concat([typed(part) for part in value.expressions])
    if isinstance(value, _TEXT):
        parts = [value.this, value.expression] if isinstance(value, exp.DPipe) else [value.this]
        return "string" if all(typed(part) == "string" for part in parts) else None
    if isinstance(value, exp.ArrayAgg | exp.ArrayUniqueAgg):
        return _list_of(typed(value.this))
    if isinstance(value, exp.Array):
        return _list_of(_common(value.expressions, typed))
    if isinstance(value, exp.Quantile | exp.ApproxQuantile):
        # It gives a list if it is asked for a list.
        one = isinstance(value.args.get("quantile"), exp.Literal)
        exact = typed(value.this) if isinstance(value, exp.ApproxQuantile) else "double"
        return exact if one else None
    if isinstance(value, exp.Struct):
        return _struct(value, typed)
    if isinstance(value, exp.Explode | exp.ArrayMax | exp.ArrayMin | exp.Flatten):
        return _element(typed(value.this))
    return next((kind for kind, classes in _ALWAYS.items() if isinstance(value, classes)), None)


def common(left: str | None, right: str | None) -> str | None:
    """The type that holds the values of both, as in a union."""
    if left is None or right is None or left == right:
        return left if left == right else None
    if {left, right} == {"date", "timestamp"}:
        return "timestamp"
    if left in _WIDTH and right in _WIDTH:
        return max(left, right, key=_WIDTH.index)
    if "double" in (left, right):
        return "double" if _is_number(left) and _is_number(right) else None
    a, b = _digits(left), _digits(right)
    if a and b:
        scale = max(a[1], b[1])
        whole = max(a[0] - a[1], b[0] - b[1])
        # Without room for all digits, Spark's versions differ in which they give up.
        return _decimal(whole + scale, scale) if whole + scale <= 38 else None
    if "float" in (left, right) and (_DECIMAL.fullmatch(left) or _DECIMAL.fullmatch(right)):
        return "double"
    return None


def _is_number(kind: str) -> bool:
    return kind in _FLOATS or _digits(kind) is not None


def _digits(kind: str | None) -> tuple[int, int] | None:
    """The digits of a decimal, and those after the point. Of an integer, those it may have."""
    if kind in _DIGITS:
        return _DIGITS[kind], 0
    found = _DECIMAL.fullmatch(kind or "")
    return (int(found[1]), int(found[2])) if found else None


def _decimal(digits: int, scale: int) -> str:
    return f"decimal({min(digits, 38)},{min(scale, 38)})"


def _literal(value: exp.Literal) -> str | None:
    if value.is_string:
        return "string"
    if not value.this.isdigit():
        # 1.5 is a decimal in SQL and a double in Python. Without the mark it may be either.
        return "double" if value.meta.get(PYTHON_FLOAT) or "e" in value.this.lower() else None
    number = int(value.this)
    return "int" if number < 2**31 else "bigint" if number < 2**63 else None


def _common(values: Iterable[exp.Expression | None], typed: Typed) -> str | None:
    kinds = [typed(v) for v in values if v is not None and not isinstance(v, exp.Null)]
    if not kinds:
        return None
    [found, *others] = kinds
    for kind in others:
        found = common(found, kind)
    return found


def _arithmetic(value: exp.Expression, typed: Typed) -> str | None:
    sides = value.this.unnest(), value.expression.unnest()
    left, right = map(typed, sides)
    if isinstance(value, exp.Add | exp.Sub) and left in ("date", "timestamp"):
        if isinstance(sides[1], exp.Interval):
            days = sides[1].text("unit").upper() in _DATE_UNITS
            return left if left == "timestamp" or days else None
        return "date" if left == "date" and right in ("tinyint", "smallint", "int") else None
    if "double" in (left, right):
        return "double"  # whatever the other is, or else Spark refuses it
    if left is None or right is None:
        return None
    if not (_DECIMAL.fullmatch(left) or _DECIMAL.fullmatch(right)):
        if isinstance(value, exp.Div):
            return "double" if _is_number(left) and _is_number(right) else None
        return common(left, right) if _is_number(left) and _is_number(right) else None
    if "float" in (left, right):
        return "double"
    a, b = (_exact(side, kind) for side, kind in zip(sides, (left, right), strict=True))
    if a is None or b is None:
        return None
    (p1, s1), (p2, s2) = a, b
    if isinstance(value, exp.Mul):
        return _fit(p1 + p2 + 1, s1 + s2)
    if isinstance(value, exp.Div):
        scale = max(6, s1 + p2 + 1)
        return _fit(p1 - s1 + s2 + scale, scale)
    scale = max(s1, s2)
    if isinstance(value, exp.Mod):
        return _fit(min(p1 - s1, p2 - s2) + scale, scale)
    return _fit(max(p1 - s1, p2 - s2) + scale + 1, scale)


def _exact(side: exp.Expression, kind: str) -> tuple[int, int] | None:
    """The digits of one side. Those of a number that is written out are counted."""
    if isinstance(side, exp.Literal):
        return len(str(int(side.this))), 0
    # Whether Spark counts those of -1 depends on how it was written.
    return None if isinstance(side, exp.Neg) and side.find(exp.Literal) else _digits(kind)


def _fit(digits: int, scale: int) -> str:
    """Spark gives up digits after the point, down to six, for those before it."""
    if digits > 38:
        whole = digits - scale
        digits, scale = 38, max(38 - whole, min(scale, 6))
    return _decimal(digits, scale)


def _sum(kind: str | None) -> str | None:
    if kind in _DIGITS:
        return "bigint"
    if kind in _FLOATS:
        return "double"
    digits = _digits(kind)
    return _decimal(digits[0] + 10, digits[1]) if digits else None


def _average(kind: str | None) -> str | None:
    if kind in _DIGITS or kind in _FLOATS:
        return "double"
    digits = _digits(kind)
    return _decimal(digits[0] + 4, digits[1] + 4) if digits else None


def _round(kind: str | None, places: exp.Expression | None) -> str | None:
    if kind in _DIGITS or kind in _FLOATS:
        return kind
    digits = _digits(kind)
    if digits is None:
        return None
    negative = isinstance(places, exp.Neg)
    text = places.this if isinstance(places, exp.Neg) else places
    if text is not None and not (isinstance(text, exp.Literal) and text.this.isdigit()):
        return None
    number = int(text.this) if text is not None else 0
    whole = digits[0] - digits[1] + 1
    if negative:
        return _decimal(max(whole, number + 1), 0)
    scale = min(digits[1], number)
    return _decimal(whole + scale, scale)


def _whole(kind: str | None) -> str | None:
    if kind in _DIGITS or kind in _FLOATS:
        return "bigint"
    digits = _digits(kind)
    return _decimal(digits[0] - digits[1] + 1, 0) if digits else None


def _concat(kinds: list[str | None]) -> str | None:
    if None in kinds:
        return None
    if all(str(kind).startswith("array<") for kind in kinds):
        return kinds[0] if len(set(kinds)) == 1 else None
    nested = ("array<", "map<", "struct<", "binary")
    return None if any(str(kind).startswith(nested) for kind in kinds) else "string"


def _list_of(kind: str | None) -> str | None:
    return f"array<{kind}>" if kind else None


def _element(kind: str | None) -> str | None:
    return kind[6:-1] if kind and kind.startswith("array<") else None


def _struct(value: exp.Struct, typed: Typed) -> str | None:
    fields = []
    for part in value.expressions:
        name = part.alias if isinstance(part, exp.Alias) else part.name
        inner = part.expression if isinstance(part, exp.PropertyEQ) else part.unalias()
        kind = typed(inner)
        if not name or kind is None:
            return None
        fields.append(f"{field_name(name)}:{kind}")
    return f"struct<{','.join(fields)}>"


def _by_name(value: exp.Anonymous, typed: Typed) -> str | None:
    name, given = value.name.lower(), value.expressions
    if name == "try_sum" and given:
        return _sum(typed(given[0]))
    if name == "try_avg" and given:
        return _average(typed(given[0]))
    if name in ("lag", "lead") and given:
        return _common([given[0], *given[2:3]], typed)
    if name == "bround" and given:
        return _round(typed(given[0]), given[1] if len(given) > 1 else None)
    if name in _SAME_NAMES and given:
        return typed(given[0])
    return _NAMED.get(name)
