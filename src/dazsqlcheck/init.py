"""Write the first contract from stored tables, or bring one up to date."""

import os
import re
from collections.abc import Mapping, Sequence
from pathlib import Path

from dazsqlcheck.contract import Contract, load_contract
from dazsqlcheck.delta import read_columns
from dazsqlcheck.errors import ContractError, StoreError
from dazsqlcheck.model import Table
from dazsqlcheck.types import family

_NAME = re.compile(r"[A-Za-z_]\w*")
_ID = re.compile(r"[0-9A-Fa-f]{32}")  # a GUID without hyphens, which may look like a name


def init_contract(
    tables: Sequence[str] | Mapping[str, str],
    path: str | os.PathLike[str],
    storage_options: Mapping[str, str] | None = None,
) -> tuple[Contract, list[str]]:
    """Copy the schemas of Delta tables into the contract at ``path``, and save it.

    ``tables`` holds table paths, or names with their paths. A path without a name is
    called after its last folder. Tables that the file already has are brought up to date,
    and the rest of the file stays. If any table cannot be read, nothing is written.

    Returns the contract and a list of what changed.
    """
    named = dict(tables) if isinstance(tables, Mapping) else name_tables(tables)
    if not named:
        raise ContractError("name at least one table")
    target = Path(path)
    if target.exists():
        contract = load_contract(target)
    else:
        contract = Contract.new(target.name.split(".")[0] or "contract", target)
    columns, failed = {}, []
    for name, location in named.items():
        if "?" in location:
            raise ContractError(
                f"{name}: give the path without what follows the `?`. It is saved in the "
                "contract, and may hold a secret."
            )
        try:
            columns[name] = read_columns(location, storage_options)
        except StoreError as error:
            failed.append(str(error))
    if failed:
        raise StoreError("\n".join(failed))
    changes = [
        change
        for name, location in named.items()
        for change in contract.put_table(name, location.rstrip("/"), columns[name])
    ]
    if changes:
        contract.save()
    return contract, changes


def name_tables(arguments: Sequence[str]) -> dict[str, str]:
    """Read ``PATH`` and ``NAME=PATH`` arguments."""
    result: dict[str, str] = {}
    for argument in arguments:
        name, equals, location = argument.partition("=")
        if not (equals and location and _NAME.fullmatch(name)):
            location = argument
            name = re.split(r"[/\\]", argument.split("?")[0].rstrip("/\\"))[-1]
            if not _NAME.fullmatch(name) or _ID.fullmatch(name):
                raise ContractError(f"{name!r} cannot name a table: write NAME={argument}")
        if name in result:
            raise ContractError(f"two tables would be named {name}: write NAME=PATH for one")
        result[name] = location
    return result


def suggest(contract: Contract) -> list[str]:
    """Guess keys and relationships from column names, as calls that would declare them.

    The names are the only evidence, so nothing is added to the contract.
    """
    tables = contract.tables
    keys = {name: key for name, table in tables.items() if (key := _likely_key(table))}
    calls = [
        f'contract.set_key("{name}", "{key}")'
        for name, key in keys.items()
        if not tables[name].keys
    ]
    linked = {(link.table, link.columns, link.to_table) for link in contract.relationships}
    for name, table in tables.items():
        for column in table.columns:
            for other, key in keys.items():
                wanted = {f"{_singular(other)}_id", f"{other}_id"} if key == "id" else {key}
                if other == name or column.name.lower() not in {w.lower() for w in wanted}:
                    continue
                if (name, (column.name,), other) in linked:
                    continue
                target = tables[other].column(key)
                if None in (column.type, target.type) or family(column.type) != family(target.type):
                    continue
                calls.append(f'contract.relate("{name}.{column.name}", "{other}.{key}")')
    return calls


def _likely_key(table: Table) -> str | None:
    if table.keys:
        declared = table.keys[0].columns
        return declared[0] if len(declared) == 1 else None
    single = _singular(table.name).lower()
    names = {column.name.lower(): column.name for column in table.columns}
    likely = (f"{single}_id", f"{table.name.lower()}_id", f"{single}_key", "id")
    return next((names[name] for name in likely if name in names), None)


def _singular(name: str) -> str:
    if name.lower().endswith("ies"):
        return name[:-3] + "y"
    return name[:-1] if name.lower().endswith("s") and not name.lower().endswith("ss") else name
