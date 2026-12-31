import json
import textwrap
from pathlib import Path

import jsonschema
import pytest
import shop
from deltalake import DeltaTable, Field, Schema
from ruamel.yaml import YAML

import dazsqlcheck as dsc

ODCS = Path(__file__).parent / "odcs" / "odcs-json-schema-v3.2.0.json"

TABLES = {
    "customers": [Field("customer_id", "long", nullable=False), Field("country", "string")],
    "orders": [
        Field("order_id", "long", nullable=False),
        Field("customer_id", "long"),
        Field("order_date", "date"),
        Field("amount", "decimal(18,2)", nullable=False),
    ],
    "order_items": [
        Field("order_id", "long", nullable=False),
        Field("line_no", "integer", nullable=False),
        Field("qty", "integer"),
    ],
}


@pytest.fixture
def lake(tmp_path):
    """Three small Delta tables in a temporary folder."""
    root = tmp_path / "lake"
    for name, fields in TABLES.items():
        DeltaTable.create(root / name, Schema(fields))
    return root


@pytest.fixture
def spark_log(tmp_path):
    """Write a Delta log by hand, as Spark would, for a table with no data."""

    def write(name, fields, protocol=None, configuration=None):
        log = tmp_path / name / "_delta_log"
        log.mkdir(parents=True)
        actions = [
            {"protocol": protocol or {"minReaderVersion": 1, "minWriterVersion": 2}},
            {
                "metaData": {
                    "id": "5fba94ed-9794-4965-ba6e-6ee3c0d22af9",
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": json.dumps({"type": "struct", "fields": fields}),
                    "partitionColumns": [],
                    "configuration": configuration or {},
                    "createdTime": 1,
                }
            },
        ]
        text = "\n".join(json.dumps(action) for action in actions)
        (log / f"{0:020}.json").write_text(text, encoding="utf-8")
        return str(tmp_path / name)

    return write


@pytest.fixture(scope="session")
def odcs_errors():
    """List what the standard's own JSON schema finds wrong with a contract."""
    schema = json.loads(ODCS.read_text(encoding="utf-8"))
    validator = jsonschema.validators.validator_for(schema)(schema)

    def errors(text):
        return [error.message for error in validator.iter_errors(YAML(typ="safe").load(text))]

    return errors


@pytest.fixture
def contract():
    return dsc.Contract(shop.CONTRACT)


@pytest.fixture
def job(tmp_path, monkeypatch):
    """Write a module called jobs and return a function that checks one of its functions."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(tmp_path)
    # Two versions of one size, written in one second, would share their bytecode.
    monkeypatch.setenv("PYTHONDONTWRITEBYTECODE", "1")

    def write(source, name="f", **options):
        text = shop.IMPORTS + textwrap.dedent(source)
        (tmp_path / "jobs.py").write_text(text, encoding="utf-8")
        return dsc.check(f"jobs:{name}", dsc.Contract(shop.CONTRACT), **options)

    return write
