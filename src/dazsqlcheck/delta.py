"""Read the schema of a Delta table from its log, without Spark and without reading rows."""

import json
import os
from collections.abc import Mapping

from dazsqlcheck.errors import StoreError
from dazsqlcheck.model import Column
from dazsqlcheck.types import from_delta

_AZURE = ("abfss://", "abfs://", "az://", "adl://", "azure://")


def read_columns(location: str, storage_options: Mapping[str, str] | None = None) -> list[Column]:
    """Return the columns of the Delta table at a path or URL."""
    try:
        from deltalake import DeltaTable
    except ImportError:
        raise StoreError(
            "reading Delta tables needs the init extra: pip install 'dazsqlcheck[init]'"
        ) from None
    options = dict(storage_options) if storage_options is not None else _sign_in(location)
    try:
        schema = json.loads(DeltaTable(location, storage_options=options).schema().to_json())
    except Exception as error:  # deltalake raises its own errors, OSError and others
        raise StoreError(f"cannot read {location}: {error}") from error
    return [
        Column(field["name"], from_delta(field["type"]), field["nullable"])
        for field in schema["fields"]
    ]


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
