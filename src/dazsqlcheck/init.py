"""Write the first contract from stored tables, or bring one up to date."""

import importlib
import inspect
import json
import os
import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from dazsqlcheck.contract import Contract, load_contract
from dazsqlcheck.delta import columns_of, read_columns
from dazsqlcheck.errors import ContractError, StoreError
from dazsqlcheck.model import Column, Relationship, Table, split_path
from dazsqlcheck.types import family

_NAME = re.compile(r"[A-Za-z_]\w*")


def init_contract(
    tables: Sequence[str] | Mapping[str, str],
    path: str | os.PathLike[str],
    storage_options: Mapping[str, str] | None = None,
    reader: str | None = None,
) -> tuple[Contract, list[str]]:
    """Copy the schemas of Delta tables into a contract, and save it.

    Tables that the file already has are brought up to date, and the rest of the file stays. If
    any table cannot be read, nothing is written.

    Parameters
    ----------
    tables
        Table paths, or names with their paths. A path without a name is called after its last
        folder. With none, every table of the contract that has a location.
    path
        The contract file. It is made if there is none.
    storage_options
        Options for the storage, as `deltalake` takes them. Without any, Azure is opened with the
        ``AZURE_`` environment variables or the sign-in of the Azure CLI.
    reader
        The ``module.function`` of a library that opens a table by its own name or location,
        which ``tables`` then holds. It is called in a real Spark session, for the columns of
        what it returns.

    Returns
    -------
    tuple of Contract and list of str
        The contract, and what changed.
    """
    target = Path(path)
    if target.exists():
        contract = load_contract(target)
    else:
        contract = Contract.new(target.name.split(".")[0] or "contract", target)
    named = _named(tables, contract, reader)
    columns = _columns(named, storage_options, reader)
    changes = []
    for name, source in named.items():
        location, alias = source.rstrip("/"), None
        if reader and "/" not in source:  # what only the library knows
            location, alias = None, source if source != name else None
        changes += contract.put_table(name, location, columns[name], alias)
    if changes:
        contract.save()
    return contract, changes


def compare_contract(
    path: str | os.PathLike[str],
    tables: Sequence[str] | Mapping[str, str] = (),
    storage_options: Mapping[str, str] | None = None,
    reader: str | None = None,
) -> list[str]:
    """List how stored tables differ from a contract. Writes nothing.

    Parameters
    ----------
    path
        The contract file.
    tables, storage_options, reader
        As in `init_contract()`.

    Returns
    -------
    list of str
        The differences. Empty if there are none.
    """
    contract = load_contract(path)
    named = _named(tables, contract, reader)
    columns = _columns(named, storage_options, reader)
    return [line for name in named for line in contract.differences(name, columns[name])]


def _named(
    tables: Sequence[str] | Mapping[str, str], contract: Contract, reader: str | None
) -> dict[str, str]:
    named = dict(tables) if isinstance(tables, Mapping) else name_tables(tables)
    if not named and not reader:
        known = contract.tables.values()
        named = {table.name: table.locations[0] for table in known if table.locations}
    if not named:
        raise ContractError("name at least one table")
    for name, location in named.items():
        if "?" in location:
            raise ContractError(
                f"{name}: give the path without what follows the `?`. It is saved in the "
                "contract, and may hold a secret."
            )
    return named


def _columns(
    named: Mapping[str, str], storage_options: Mapping[str, str] | None, reader: str | None
) -> dict[str, list[Column]]:
    """The columns of every table, or an error that names all that could not be read."""
    read = _reader(reader) if reader else lambda place: read_columns(place, storage_options)
    columns, failed = {}, []
    for name, location in named.items():
        try:
            columns[name] = read(location)
        except StoreError as error:
            failed.append(str(error))
    if failed:
        raise StoreError("\n".join(failed))
    return columns


def _reader(path: str) -> Callable[[str], list[Column]]:
    """Read columns through a function or method of a library, by its full import path."""
    if "." not in path:
        raise ValueError(f"{path!r}: write a reader as module.function")
    module, names = split_path(path)
    try:
        function: Any = importlib.import_module(module)
        for name in names:
            # A method needs an object. One that takes arguments to make needs a function.
            function = getattr(function() if inspect.isclass(function) else function, name)
        parameters = inspect.signature(function).parameters.values()
    except Exception as error:  # whatever a library does when it is imported
        raise StoreError(
            f"cannot use the reader {path}: {type(error).__name__}: {error}"
        ) from error
    sessions = [p.name for p in parameters if _takes_session(p)]
    given = {name: _session() for name in sessions}
    # The table is the first parameter left, by name where a session may stand before it.
    first = next((p for p in parameters if p.name not in given), None)
    by_name = first is not None and first.kind is first.POSITIONAL_OR_KEYWORD

    def read(table: str) -> list[Column]:
        try:
            if by_name:
                frame = function(**given, **{first.name: table})
            else:
                frame = function(table, **given)
            schema = getattr(frame, "schema", None)
            if schema is None:
                raise TypeError(f"it returned {type(frame).__name__}, not a DataFrame")
            return columns_of(json.loads(schema.json()))
        except Exception as error:
            raise StoreError(
                f"{path} cannot read {table}: {type(error).__name__}: {error}"
            ) from error

    return read


def _takes_session(parameter: inspect.Parameter) -> bool:
    if parameter.default is not parameter.empty:
        return False
    return parameter.name == "spark" or "SparkSession" in str(parameter.annotation)


def _session() -> Any:
    from pyspark.sql import SparkSession

    return SparkSession.builder.getOrCreate()


def name_tables(arguments: Sequence[str]) -> dict[str, str]:
    """Read ``PATH`` and ``NAME=PATH`` arguments."""
    result: dict[str, str] = {}
    for argument in arguments:
        name, equals, location = argument.partition("=")
        if not (equals and location and _NAME.fullmatch(name)):
            location = argument
            name = re.split(r"[/\\]", argument.split("?")[0].rstrip("/\\"))[-1]
            if not _NAME.fullmatch(name):
                raise ContractError(f"{name!r} cannot name a table: write NAME={argument}")
        if name in result:
            raise ContractError(f"two tables would be named {name}: write NAME=PATH for one")
        result[name] = location
    return result


def suggest(contract: Contract) -> list[str]:
    """Guess keys and relationships from column names, as calls that would declare them.

    The names are the only evidence, so nothing is added to the contract.
    """
    keys, links = candidates(contract)
    return [key_call(name, key) for name, key in keys.items()] + [link_call(link) for link in links]


def key_call(table: str, column: str) -> str:
    return f'contract.set_key("{table}", "{column}")'


def link_call(link: Relationship) -> str:
    return (
        f'contract.relate("{link.table}.{link.columns[0]}", "{link.to_table}.{link.to_columns[0]}")'
    )


def candidates(contract: Contract) -> tuple[dict[str, str], list[Relationship]]:
    """Guess keys, by table, and relationships from column names. None of them is declared."""
    tables = contract.tables
    keys = {name: key for name, table in tables.items() if (key := _likely_key(table))}
    linked = {(link.table, link.columns, link.to_table) for link in contract.relationships}
    links = []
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
                links.append(Relationship(name, (column.name,), other, (key,)))
    return {name: key for name, key in keys.items() if not tables[name].keys}, links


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
