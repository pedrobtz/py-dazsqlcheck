import pytest

from dazsqlcheck.types import family, from_delta, normalise


@pytest.mark.parametrize(
    ("written", "spark"),
    [
        ("LONG", "bigint"),
        ("integer", "int"),
        ("decimal(18, 2)", "decimal(18,2)"),
        ("DECIMAL", "decimal(10,0)"),
        ("Array< Long >", "array<bigint>"),
        ("struct<Long: long, `a b`:short>", "struct<Long:bigint,`a b`:smallint>"),
        ("map<string,struct<long:byte>>", "map<string,struct<long:tinyint>>"),
        ("timestamp_ntz", "timestamp_ntz"),
    ],
)
def test_normalise(written, spark):
    assert normalise(written) == spark
    assert normalise(spark) == spark


def test_nested_delta_types():
    struct = {
        "type": "struct",
        "fields": [
            {"name": "a", "type": "long"},
            {
                "name": "b c",
                "type": {"type": "array", "elementType": "short", "containsNull": True},
            },
        ],
    }
    kind = {"type": "map", "keyType": "string", "valueType": struct}
    assert from_delta(kind) == "map<string,struct<a:bigint,`b c`:array<smallint>>>"


@pytest.mark.parametrize(
    ("left", "right", "same"),
    [
        ("int", "bigint", True),
        ("varchar(10)", "string", True),
        ("decimal(18,2)", "decimal(20,0)", True),
        ("string", "bigint", False),
        ("double", "bigint", False),
        ("decimal(18,2)", "bigint", False),
        ("date", "timestamp", False),
        ("array<int>", "array<string>", False),
    ],
)
def test_family(left, right, same):
    assert (family(left) == family(right)) is same
