"""Test keys and relationships on the stored rows: those declared, or those guessed."""

import datetime
import os
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from dazsqlcheck.contract import Contract, load_contract
from dazsqlcheck.delta import read_columns, read_rows
from dazsqlcheck.errors import ContractError, StoreError
from dazsqlcheck.init import candidates, key_call, link_call
from dazsqlcheck.model import Column, Key, Relationship, Table

SAMPLE = 1_000_000  # rows, if a sample is asked for without a number


@dataclass(frozen=True)
class Evidence:
    """What the rows of a table say of one key, relationship or required column.

    ``verdict`` is "holds", "fails", "not tested", or "not refuted" if only a sample was read.
    """

    about: str
    verdict: str
    rows: int | None = None  # that were read
    problems: tuple[str, ...] = ()
    table: str = ""
    columns: tuple[str, ...] = ()
    link: Relationship | None = None  # None for a key or a required column
    partly: bool = False  # a relationship that some rows follow, and not all

    @property
    def call(self) -> str:
        """The call that declares a candidate."""
        return link_call(self.link) if self.link else key_call(self.table, self.columns[0])

    def __str__(self) -> str:
        read = "" if self.rows is None else f" ({_count(self.rows, 'row')} read)"
        what = "".join(f"\n             {problem}" for problem in self.problems)
        return f"{self.verdict:<13}{self.about}{read}{what}"


def verify_contract(
    path: str | os.PathLike[str],
    locations: Mapping[str, str] | None = None,
    storage_options: Mapping[str, str] | None = None,
    sample: int | None = None,
    allow_orphans: bool = False,
) -> tuple[Contract, list[Evidence]]:
    """Test on the data what a contract declares of its stored tables.

    That is its keys, its relationships, and the columns it says are required where the store
    does not enforce it. If everything holds, the date is recorded in the file, for reports to
    show.

    Parameters
    ----------
    path
        The contract file.
    locations
        Where to read a table, if not at its first location in the contract.
    storage_options
        Options for the storage, as `deltalake` takes them. Without any, Azure is opened with the
        ``AZURE_`` environment variables or the sign-in of the Azure CLI.
    sample
        Read only that many rows of each table. This can refute, and never confirms, so nothing
        is recorded.
    allow_orphans
        Accept rows that point at no row, unless all of a table do.

    Returns
    -------
    tuple of Contract and list of Evidence
        The contract, and what the rows say of each thing declared.
    """
    contract = load_contract(path)
    store = _Store(contract, locations, storage_options, sample)
    stored = [table for table in contract.tables.values() if table.stored]
    evidence = [store.key(table, key) for table in stored for key in table.keys]
    for table in stored:
        evidence += store.required(table)
    names = {table.name for table in stored}
    evidence += [
        store.relationship(link, allow_orphans)
        for link in contract.relationships
        if {link.table, link.to_table} <= names
    ]
    if not evidence:
        raise ContractError(f"{path} declares no key of a stored table: there is nothing to test")
    if all(item.verdict == "holds" for item in evidence) and contract.record_verified(
        datetime.date.today().isoformat()
    ):
        contract.save()
    return contract, evidence


def try_candidates(
    contract: Contract,
    storage_options: Mapping[str, str] | None = None,
    sample: int | None = None,
) -> list[Evidence]:
    """Test the keys and relationships that the column names suggest. Declares nothing.

    A relationship is tested only if the key it points at is declared, or was not refuted.
    """
    store = _Store(contract, None, storage_options, sample)
    tables = contract.tables
    keys, links = candidates(contract)
    refuted, evidence = set(), []
    for name, column in keys.items():
        found = store.key(tables[name], Key((column,), strict=True))
        evidence.append(found)
        if found.verdict not in ("holds", "not refuted"):
            refuted.add((name, column))
    for link in links:
        if (link.to_table, *link.to_columns) not in refuted:
            evidence.append(store.relationship(link))
    return evidence


class _Store:
    """The stored tables of a contract, and the questions asked of them."""

    def __init__(
        self,
        contract: Contract,
        locations: Mapping[str, str] | None,
        storage_options: Mapping[str, str] | None,
        sample: int | None,
    ) -> None:
        if sample is not None and sample < 1:
            raise ValueError("a sample needs at least one row")
        for name in locations or {}:
            contract.table(name)
        self._contract, self._locations = contract, dict(locations or {})
        self._options, self._sample = storage_options, sample
        self._read: dict[str, dict[str, Column] | StoreError] = {}

    def key(self, table: Table, key: Key) -> Evidence:
        about = f"{table.name}: key {', '.join(key.columns)}"
        size = len(key.columns)
        try:
            names = self._columns(table, key.columns)
            # The engine counts one group per value, and one pass answers every question.
            row = self._ask(
                {"t": table},
                f"WITH g AS ({self._groups('t', names)}) "
                f"SELECT sum(n) AS total, sum(CASE WHEN {_null('g', size)} THEN n END) AS nulls, "
                f"sum(CASE WHEN {_twice(size)} THEN 1 END) AS repeated, "
                f"sum(CASE WHEN {_twice(size)} THEN n END) AS repeats, "
                f"max(CASE WHEN {_twice(size)} THEN {_shown('g', size)} END) AS example FROM g",
            )
        except StoreError as error:
            return Evidence(about, "not tested", problems=(str(error),))
        problems = []
        if key.strict and row["nulls"]:
            problems.append(f"NULL in {_count(row['nulls'], 'row')}")
        if row["repeated"]:
            problems.append(
                f"{_count(row['repeated'], 'value')} in {_count(row['repeats'], 'row')}, "
                f"such as {row['example']}"
            )
        return self._evidence(about, row["total"], problems, table=table.name, columns=key.columns)

    def required(self, table: Table) -> Iterator[Evidence]:
        """The columns that only the contract says are never NULL, and that no key covers."""
        covered = {name for key in table.keys if key.strict for name in key.columns}
        names = [c.name for c in table.columns if not c.nullable and c.name not in covered]
        for name in names:
            about = f"{table.name}.{name}: required"
            try:
                (column,) = self._columns(table, [name])
                if not self._stored(table)[name.lower()].nullable:
                    continue
                row = self._ask(
                    {"t": table},
                    f"SELECT count(*) AS total, count(c) AS filled "
                    f"FROM (SELECT {column} AS c FROM t{self._limit()})",
                )
            except StoreError as error:
                yield Evidence(about, "not tested", problems=(str(error),))
                continue
            nulls = row["total"] - row["filled"]
            problems = [f"NULL in {_count(nulls, 'row')}"] if nulls else []
            yield self._evidence(about, row["total"], problems)

    def relationship(self, link: Relationship, allow_orphans: bool = False) -> Evidence:
        about, size = str(link), len(link.columns)
        child, parent = self._contract.table(link.table), self._contract.table(link.to_table)
        try:
            left = self._columns(child, link.columns)
            right = self._columns(parent, link.to_columns)
            to = ", ".join(f"{name} AS k{i}" for i, name in enumerate(right))
            on = " AND ".join(f"g.k{i} = p.k{i}" for i in range(size))
            lost = f"p.k0 IS NULL AND NOT ({_null('g', size)})"
            # The child is opened first: a row that comes in between would look like an orphan
            # if its parent had been read before it.
            row = self._ask(
                {"t": child, "u": parent},
                f"WITH g AS ({self._groups('t', left)}), p AS (SELECT DISTINCT {to} FROM u) "
                f"SELECT sum(g.n) AS total, sum(CASE WHEN {_null('g', size)} THEN 0 ELSE g.n END) "
                f"AS filled, sum(CASE WHEN {lost} THEN g.n END) AS orphans, "
                f"max(CASE WHEN {lost} THEN {_shown('g', size)} END) AS example "
                f"FROM g LEFT JOIN p ON {on}",
            )
        except StoreError as error:
            return Evidence(about, "not tested", problems=(str(error),), link=link)
        orphans, filled = row["orphans"] or 0, row["filled"] or 0
        problems = []
        if orphans:
            problems.append(
                f"no match for {orphans:,} of {_count(filled, 'row')}, such as {row['example']}"
            )
        partly = 0 < orphans < filled
        return self._evidence(
            about,
            row["total"],
            problems,
            passed=not orphans or (allow_orphans and partly),
            link=link,
            partly=partly,
        )

    # Reading

    def _evidence(
        self,
        about: str,
        rows: int | None,
        problems: list[str],
        passed: bool | None = None,
        **about_it: Any,
    ) -> Evidence:
        if passed is None:
            passed = not problems
        verdict = "fails" if not passed else "not refuted" if self._sample else "holds"
        return Evidence(about, verdict, rows or 0, tuple(problems), **about_it)

    def _location(self, table: Table) -> str:
        if table.name in self._locations:
            return self._locations[table.name]
        if not table.locations:
            raise StoreError(f"the contract gives no location of {table.name}")
        return table.locations[0]

    def _stored(self, table: Table) -> dict[str, Column]:
        """The columns in the store, by their names in lower case."""
        if table.name not in self._read:
            try:
                columns = read_columns(self._location(table), self._options)
                self._read[table.name] = {column.name.lower(): column for column in columns}
            except StoreError as error:
                self._read[table.name] = error
        found = self._read[table.name]
        if isinstance(found, StoreError):
            raise found
        return found

    def _columns(self, table: Table, names: Sequence[str]) -> list[str]:
        """The names that the store has for some columns, quoted."""
        stored = self._stored(table)
        if missing := [name for name in names if name.lower() not in stored]:
            raise StoreError(f"the stored table {table.name} has no column {', '.join(missing)}")
        return [f'"{stored[name.lower()].name.replace(chr(34), chr(34) * 2)}"' for name in names]

    def _limit(self) -> str:
        return f" LIMIT {self._sample}" if self._sample else ""

    def _groups(self, table: str, names: Sequence[str]) -> str:
        """A query that counts the rows of each value of some columns: k0, k1, ... and n."""
        inner = ", ".join(f"{name} AS k{i}" for i, name in enumerate(names))
        keys = ", ".join(f"k{i}" for i in range(len(names)))
        return (
            f"SELECT {keys}, count(*) AS n FROM (SELECT {inner} FROM {table}{self._limit()}) "
            f"GROUP BY {keys}"
        )

    def _ask(self, tables: Mapping[str, Table], sql: str) -> dict[str, Any]:
        where = {name: self._location(table) for name, table in tables.items()}
        return read_rows(where, sql, self._options)[0]


def _null(table: str, size: int) -> str:
    return " OR ".join(f"{table}.k{i} IS NULL" for i in range(size))


def _twice(size: int) -> str:
    return f"n > 1 AND NOT ({_null('g', size)})"


def _shown(table: str, size: int) -> str:
    return f"concat_ws(', ', {', '.join(f'CAST({table}.k{i} AS VARCHAR)' for i in range(size))})"


def _count(number: int, noun: str) -> str:
    return f"{number:,} {noun}{'' if number == 1 else 's'}"
