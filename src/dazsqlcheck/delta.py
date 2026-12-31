"""Read Delta tables without Spark: the schema from the log, or the answer to a query."""

import json
import os
from collections.abc import Mapping
from typing import Any

from dazsqlcheck.errors import StoreError
from dazsqlcheck.model import Column
from dazsqlcheck.types import from_delta

_AZURE = ("abfss://", "abfs://", "az://", "adl://", "azure://")


def read_columns(location: str, storage_options: Mapping[str, str] | None = None) -> list[Column]:
    """Return the columns of the Delta table at a path or URL."""
    table = _open(location, storage_options)
    return columns_of(json.loads(table.schema().to_json()))


def columns_of(schema: dict[str, Any]) -> list[Column]:
    """Read a schema in the JSON of Delta's log, which is also that of Spark's own schemas."""
    return [
        Column(field["name"], from_delta(field["type"]), field["nullable"])
        for field in schema["fields"]
    ]


def read_rows(
    locations: Mapping[str, str], sql: str, storage_options: Mapping[str, str] | None = None
) -> list[dict[str, Any]]:
    """Run a query over Delta tables, given by the names it uses and opened in that order.

    delta-rs has a query engine. It reads no more columns than the query needs, and leaves out
    the rows that a deletion vector marks.
    """
    tables = {name: _open(place, storage_options) for name, place in locations.items()}
    from deltalake import QueryBuilder

    try:
        engine = QueryBuilder()
        for name, table in tables.items():
            engine = engine.register(name, table)
        found = engine.execute(sql).read_all()
        columns = [column.to_pylist() for column in found.columns]
    except Exception as error:
        raise StoreError(f"cannot read {', '.join(locations.values())}: {error}") from error
    return [dict(zip(found.column_names, row, strict=True)) for row in zip(*columns, strict=True)]


def _open(location: str, storage_options: Mapping[str, str] | None) -> Any:
    try:
        from deltalake import DeltaTable
    except ImportError:
        raise StoreError(
            "reading Delta tables needs the init extra: pip install 'dazsqlcheck[init]'"
        ) from None
    options = dict(storage_options) if storage_options is not None else _sign_in(location)
    try:
        return DeltaTable(location, storage_options=options)
    except Exception as error:  # deltalake raises its own errors, OSError and others
        raise StoreError(f"cannot read {location}: {error}") from error


def _sign_in(location: str) -> dict[str, str]:
    """Use the Azure CLI's sign-in, unless the environment already holds one.

    deltalake reads the AZURE_ variables by itself.
    """
    if not location.startswith(_AZURE):
        return {}
    chosen = ("KEY", "TOKEN", "SECRET", "CLIENT_ID", "MSI_ENDPOINT", "FEDERATED_TOKEN_FILE")
    if any(name.startswith("AZURE_") and name.endswith(chosen) for name in os.environ):
        return {}
    return {"azure_use_azure_cli": "true"}
