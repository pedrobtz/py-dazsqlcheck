"""Tables, keys and relationships, kept in an Open Data Contract Standard file."""

import copy
import difflib
import hashlib
import os
import re
import tempfile
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from dazsqlcheck.errors import ContractError
from dazsqlcheck.model import (
    Column,
    Key,
    Relationship,
    Table,
    Verified,
    find_location,
    find_table,
)
from dazsqlcheck.types import family, normalise
from dazsqlcheck.yamlfile import YamlText

API_VERSION = "v3.2.0"
_NAME = re.compile(r"[A-Za-z_]\w*")
_VERIFIED = "dazsqlcheckVerified"


class Contract:
    """An ODCS file: read it, add keys and relationships, and save it.

    A change that would make the contract invalid raises `ContractError` and leaves the
    contract as it was. Nothing is written until `save()`.
    """

    def __init__(self, text: str, path: str | os.PathLike[str] | None = None) -> None:
        self.path = Path(path) if path is not None else None
        self._load(text)

    @classmethod
    def new(cls, id: str, path: str | os.PathLike[str] | None = None) -> "Contract":
        """Start an empty contract."""
        head = {
            "apiVersion": API_VERSION,
            "kind": "DataContract",
            "id": id,
            "version": "0.1.0",
            "status": "draft",
            "schema": [],
        }
        document = YamlText()
        document.data = head
        return cls(document.text(), path)

    @property
    def tables(self) -> dict[str, Table]:
        """The tables, by name."""
        return dict(self._tables)

    @property
    def relationships(self) -> tuple[Relationship, ...]:
        """The declared relationships."""
        return self._relationships

    @property
    def verified(self) -> Verified | None:
        """When everything declared was last tested on the data, or None if it never was."""
        values = [
            item.get("value")
            for item in _dicts(self._document.data.get("customProperties"), "customProperties")
            if item.get("property") == _VERIFIED
        ]
        value = values[-1] if values else None
        if not isinstance(value, dict) or not value.get("date"):
            return None
        return Verified(str(value["date"]), value.get("declared") == self._declared())

    def record_verified(self, date: str) -> bool:
        """Record that all that is declared now was tested on a date. Say whether that is new."""
        if self.verified == Verified(date, True):
            return False
        value = {"date": date, "declared": self._declared()}
        entries = self._document.data.get("customProperties")
        for item in _dicts(entries, "customProperties"):
            if item.get("property") == _VERIFIED:
                item["value"] = value
                return True
        if entries is None:
            entries = self._document.data["customProperties"] = []
        entries.append({"property": _VERIFIED, "value": value})
        return True

    def table(self, name: str) -> Table:
        """The table of this name in the contract. Raises if there is none."""
        return _find(self._tables, name)

    def find_table(self, name: str) -> Table | None:
        """Find a table by its name, its physical name, an alias or a Databricks name."""
        return find_table(self._tables.values(), name)

    def find_location(self, path: str) -> Table | None:
        """Find the table stored at a path."""
        return find_location(self._tables.values(), path)

    def set_key(self, table: str, *columns: str) -> None:
        """Declare the primary key of a table, in place of the one it had."""
        if not columns:
            raise ContractError(f"name at least one key column of {table}")
        if len(set(columns)) != len(columns):
            raise ContractError(f"a key column of {table} is named twice")
        for column in columns:
            self._column(table, column)
        with self._change(table):
            for entry in self._entry(table)["properties"]:
                entry.pop("primaryKey", None)
                entry.pop("primaryKeyPosition", None)
                if entry["name"] in columns:
                    entry["primaryKey"] = True
                    entry["primaryKeyPosition"] = columns.index(entry["name"]) + 1

    def relate(self, columns: str | Sequence[str], to: str | Sequence[str]) -> None:
        """Declare that ``table.column`` refers to the key ``table.column`` of another table.

        Give two lists of the same length for a key of several columns. Declaring the same
        relationship again changes nothing.
        """
        left = [columns] if isinstance(columns, str) else list(columns)
        right = [to] if isinstance(to, str) else list(to)
        new = self._relationship(left, right)
        if new in self._relationships:
            return
        with self._change(new.table):
            if len(left) == 1:
                holder = self._property(new.table, new.columns[0])
                entry: dict[str, Any] = {"type": "foreignKey", "to": right[0]}
            else:
                holder = self._entry(new.table)
                entry = {"type": "foreignKey", "from": left, "to": right}
            holder.setdefault("relationships", []).append(entry)

    def put_table(
        self,
        name: str,
        location: str | None,
        columns: Sequence[Column],
        alias: str | None = None,
    ) -> list[str]:
        """Add a table, or bring the columns of one up to date. Return what changed.

        ``alias`` is another name for a new table, by which a library knows it.

        Keys, relationships, descriptions and other fields stay. ``required`` is added when
        the store says NOT NULL, and is never taken away, because most tables hold no NULLs
        and do not say so.
        """
        if not _NAME.fullmatch(name):
            raise ContractError(
                f"{name!r} cannot name a table: use letters, digits and underscores"
            )
        if name not in self._tables:
            entry: dict[str, Any] = {"name": name, "physicalType": "table"}
            custom = {"location": location, "aliases": [alias] if alias else None}
            if given := [{"property": k, "value": v} for k, v in custom.items() if v]:
                entry["customProperties"] = given
            entry["properties"] = [_new_property(column) for column in columns]
            with self._change() as schema:
                schema.append(entry)
            return [f"{name}: added, {len(columns)} columns"]
        known = self._tables[name]
        if location is not None and location not in known.locations:
            raise ContractError(
                f"{name} is already in the contract, at {', '.join(known.locations) or 'no location'}, "
                f"not {location}. Give the new table another name, or add the location by hand."
            )
        return self._refresh(known, columns)

    def differences(self, name: str, columns: Sequence[Column]) -> list[str]:
        """What `put_table` would change, or could not because the contract uses a column."""
        if name not in self._tables:
            return [f"{name}: not in the contract"]
        known = self._tables[name]
        stored = {column.name for column in columns}
        result = []
        for column in known.columns:
            if column.name not in stored:
                uses = "; ".join(self._uses(known, column.name))
                result.append(f"{name}.{column.name}: removed{f' ({uses})' if uses else ''}")
        for column in columns:
            label, old = f"{name}.{column.name}", known.column(column.name)
            if old is None:
                result.append(f"{label}: added, {column.type}")
                continue
            if old.type != column.type:
                result.append(f"{label}: {old.type or 'no type'} -> {column.type}")
            if old.nullable and not column.nullable:
                result.append(f"{label}: now required")
        return result

    def text(self) -> str:
        """The contract as YAML, with ``\\n`` at the end of each line."""
        return self._document.text()

    def save(self, path: str | os.PathLike[str] | None = None) -> None:
        """Write the contract, to the file it came from unless another is given."""
        target = Path(path) if path is not None else self.path
        if target is None:
            raise ContractError("this contract has no file yet: give save() a path")
        target.parent.mkdir(parents=True, exist_ok=True)
        # Written beside the target and moved over it, so a failure leaves the old file whole.
        handle, name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
        try:
            with open(handle, "w", encoding="utf-8", newline=self._newline) as file:
                file.write(self.text())
            if target.exists():
                os.chmod(name, target.stat().st_mode)
            else:
                os.chmod(name, 0o644)
            os.replace(name, target)
        except BaseException:
            Path(name).unlink(missing_ok=True)
            raise
        self.path = target

    # Reading

    def _load(self, text: str) -> None:
        self._newline = "\r\n" if "\r\n" in text else "\n"
        document = YamlText(text.replace("\r\n", "\n"))
        tables, relationships = _read(document.data)
        self._document, self._tables, self._relationships = document, tables, relationships

    @contextmanager
    def _change(self, table: str | None = None) -> Iterator[list[Any]]:
        """Change one table, or append one, and undo it if the result is not valid."""
        schema = self._schema()
        length = len(schema)
        at = next((i for i, entry in enumerate(schema) if entry["name"] == table), None)
        before = copy.deepcopy(schema[at]) if at is not None else None
        try:
            yield schema
            self._tables, self._relationships = _read(self._document.data)
        except ContractError:
            del schema[length:]
            if at is not None:
                schema[at] = before
            raise

    def _schema(self) -> list[Any]:
        if self._document.data.get("schema") is None:
            self._document.data["schema"] = []
        return self._document.data["schema"]

    def _entry(self, table: str) -> dict[str, Any]:
        return next(entry for entry in self._schema() if entry["name"] == table)

    def _property(self, table: str, column: str) -> dict[str, Any]:
        return next(p for p in self._entry(table)["properties"] if p["name"] == column)

    def _column(self, table: str, column: str) -> Column:
        return _find_column(self._tables, table, column)

    def _relationship(self, left: Sequence[str], right: Sequence[str]) -> Relationship:
        pairs = [_split(name) for name in left], [_split(name) for name in right]
        return _relationship(self._tables, *pairs)

    def _refresh(self, known: Table, columns: Sequence[Column]) -> list[str]:
        stored = {column.name: column for column in columns}
        gone = [c.name for c in known.columns if c.name not in stored]
        if used := [
            f"{known.name}.{name} ({why})" for name in gone for why in self._uses(known, name)
        ]:
            raise ContractError(
                "no longer in the stored table, but used in the contract: "
                f"{', '.join(used)}. Change the contract first."
            )
        changes = self.differences(known.name, columns)
        with self._change(known.name):
            entries = self._entry(known.name)["properties"]
            for position in reversed(range(len(entries))):
                if entries[position]["name"] in gone:
                    del entries[position]
            for column in columns:
                old = known.column(column.name)
                if old is None:
                    entries.append(_new_property(column))
                    continue
                entry = self._property(known.name, column.name)
                if old.type != column.type:
                    entry["physicalType"] = column.type
                if old.nullable and not column.nullable:
                    entry["required"] = True
        return changes

    def _declared(self) -> str:
        """A short text that changes with any key, relationship or required column.

        Not with what no data can show: what a function returns.
        """
        stored = {table.name: table for table in self._tables.values() if table.stored}
        facts = [
            f"{table.name} key {sorted(key.columns)}"
            for table in stored.values()
            for key in table.keys
        ]
        facts += [
            f"{t.name}.{c.name}" for t in stored.values() for c in t.columns if not c.nullable
        ]
        facts += [
            str(link) for link in self._relationships if {link.table, link.to_table} <= set(stored)
        ]
        return hashlib.sha256("\n".join(sorted(facts)).encode()).hexdigest()[:12]

    def _uses(self, table: Table, column: str) -> Iterator[str]:
        for key in table.keys:
            if column in key.columns:
                yield f"key {', '.join(key.columns)}"
        for link in self._relationships:
            here = (link.table, link.columns), (link.to_table, link.to_columns)
            if any(name == table.name and column in columns for name, columns in here):
                yield f"relationship {link}"


def load_contract(path: str | os.PathLike[str]) -> Contract:
    """Read an ODCS file."""
    try:
        text = Path(path).read_bytes().decode("utf-8")
    except FileNotFoundError:
        raise ContractError(f"no contract at {path}") from None
    except UnicodeDecodeError as error:
        raise ContractError(f"{path}: not UTF-8 text: {error}") from error
    try:
        return Contract(text, path)
    except ContractError as error:
        raise ContractError(f"{path}: {error}") from error


def describe(table: Table) -> str:
    """A table that a function returns, as an entry for the ``schema`` of a contract."""
    primary = next((key.columns for key in table.keys if key.strict), ())
    entry: dict[str, Any] = {"name": table.name, "physicalType": "function", "properties": []}
    unknown = []
    for column in table.columns:
        item = _new_property(column)
        if column.type is None:
            del item["physicalType"]
            unknown.append(column.name)
        if column.name in primary:
            item["primaryKey"] = True
            item["primaryKeyPosition"] = primary.index(column.name) + 1
        entry["properties"].append(item)
    file = YamlText()
    file.data = [entry]
    notes = [
        f"# The type of {name} is not known. A cast in the function settles it.\n"
        for name in unknown
    ]
    if not primary:
        found = next((f"One row per {', '.join(k.columns)}, but NULL" for k in table.keys), "")
        notes.append(f"# {found or 'No key was found'}{' may be among them' if found else ''}.\n")
    return "".join(notes) + file.text()


def _new_property(column: Column) -> dict[str, Any]:
    entry: dict[str, Any] = {"name": column.name, "physicalType": column.type}
    if not column.nullable:
        entry["required"] = True
    return entry


# From the document to the model


def _read(data: Any) -> tuple[dict[str, Table], tuple[Relationship, ...]]:
    if not isinstance(data, dict) or data.get("kind") != "DataContract":
        raise ContractError("not an ODCS contract: `kind: DataContract` is missing")
    version = str(data.get("apiVersion", ""))
    if not version.startswith("v3."):
        raise ContractError(f"ODCS version {version or 'missing'}: only v3 is supported")
    entries = _dicts(data.get("schema"), "schema")
    servers = _dicts(data.get("servers"), "servers")
    tables: dict[str, Table] = {}
    owners: dict[str, str] = {}
    for entry in entries:
        table = _read_table(entry, servers)
        if table.name in tables:
            raise ContractError(f"two tables are named {table.name}")
        tables[table.name] = table
        for name in (table.name, *table.aliases):
            if (owner := owners.setdefault(name.lower(), table.name)) != table.name:
                raise ContractError(f"{owner} and {table.name} are both known as {name}")
    return tables, tuple(_read_relationships(entries, tables))


def _dicts(value: Any, where: str) -> list[dict[str, Any]]:
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ContractError(f"{where}: expected a list of mappings")
    return value


def _name_of(entry: dict[str, Any], where: str) -> str:
    name = entry.get("name")
    if not isinstance(name, str) or not name:
        raise ContractError(f"{where}: an entry has no name")
    return name


def _read_table(entry: dict[str, Any], servers: list[dict[str, Any]]) -> Table:
    name = _name_of(entry, "schema")
    columns: list[Column] = []
    primary: list[tuple[int, str]] = []
    keys: list[Key] = []
    seen: set[str] = set()
    for item in _dicts(entry.get("properties"), f"{name}.properties"):
        column = _name_of(item, name)
        # Spark finds columns without regard to case, so these two would be one.
        if column.lower() in seen:
            raise ContractError(f"{name}: two columns are named {column}")
        seen.add(column.lower())
        is_primary = item.get("primaryKey") is True
        nullable = not (item.get("required") is True or is_primary)
        kind = item.get("physicalType")
        columns.append(Column(column, normalise(kind) if isinstance(kind, str) else None, nullable))
        if is_primary:
            position = item.get("primaryKeyPosition", -1)
            primary.append((position if isinstance(position, int) else -1, column))
        if item.get("unique") is True or _no_duplicates(item, name):
            keys.append(Key((column,), strict=not nullable))
    if primary:
        primary.sort(key=lambda pair: pair[0])
        keys.insert(0, Key(tuple(column for _, column in primary), strict=True))
    nullable_of = {column.name: column.nullable for column in columns}
    for rule in _no_duplicates(entry, name):
        named = (rule.get("arguments") or {}).get("properties") or []
        if unknown := [column for column in named if column not in nullable_of]:
            raise ContractError(f"{name}: a duplicateValues rule names {unknown[0]}, not a column")
        if named:
            keys.append(Key(tuple(named), strict=not any(nullable_of[c] for c in named)))
    unique: dict[frozenset[str], Key] = {}
    for key in keys:
        unique.setdefault(frozenset(key.columns), key)
    stored = entry.get("physicalType") != "function"
    locations = _custom(entry, "location")
    if stored and not locations:
        paths = [server.get("location") for server in servers]
        locations = [p.replace("{model}", name) for p in paths if "{model}" in str(p)]
    return Table(
        name,
        tuple(columns),
        tuple(unique.values()),
        tuple(locations),
        tuple(_aliases(entry, servers)),
        stored,
    )


def _custom(entry: dict[str, Any], key: str) -> list[str]:
    """The values of a custom property that holds one text or a list of them."""
    values = [
        item["value"]
        for item in _dicts(entry.get("customProperties"), f"{entry['name']}.customProperties")
        if item.get("property") == key and item.get("value")
    ]
    return [str(v) for value in values for v in (value if isinstance(value, list) else [value])]


def _aliases(entry: dict[str, Any], servers: list[dict[str, Any]]) -> list[str]:
    """Every other name the table is read by."""
    physical = entry.get("physicalName")
    names = [physical] if isinstance(physical, str) and physical != entry["name"] else []
    names += _custom(entry, "aliases")
    base = physical if isinstance(physical, str) else entry["name"]
    for server in servers:
        if server.get("type") == "databricks" and server.get("schema"):
            short = f"{server['schema']}.{base}"
            names.append(short)
            if server.get("catalog"):
                names.append(f"{server['catalog']}.{short}")
    return list(dict.fromkeys(names))


def _no_duplicates(entry: dict[str, Any], where: str) -> list[dict[str, Any]]:
    """The quality rules that allow no duplicate at all."""
    return [
        rule
        for rule in _dicts(entry.get("quality"), f"{where}.quality")
        if rule.get("metric") == "duplicateValues"
        and rule.get("mustBe") == 0
        and rule.get("mustBe") is not False
    ]


def _read_relationships(
    entries: list[dict[str, Any]], tables: dict[str, Table]
) -> Iterator[Relationship]:
    ids = _ids(entries)
    for entry in entries:
        table = entry["name"]
        for item in _dicts(entry.get("relationships"), f"{table}.relationships"):
            left, right = item.get("from"), item.get("to")
            if left is None or right is None:
                raise ContractError(f"{table}: a relationship needs both `from` and `to`")
            yield _relationship(tables, _references(left, ids), _references(right, ids))
        for column in entry.get("properties") or []:
            where = f"{table}.{column['name']}"
            for item in _dicts(column.get("relationships"), f"{where}.relationships"):
                if item.get("to") is None:
                    raise ContractError(f"{where}: a relationship needs `to`")
                yield _relationship(tables, [(table, column["name"])], _references(item["to"], ids))


def _ids(entries: list[dict[str, Any]]) -> dict[str, tuple[str, str]]:
    """Map ODCS's long references, which use ids, to table and column names."""
    return {
        f"schema/{entry['id']}/properties/{column['id']}": (entry["name"], column["name"])
        for entry in entries
        for column in entry.get("properties") or []
        if "id" in entry and "id" in column
    }


def _references(value: Any, ids: dict[str, tuple[str, str]]) -> list[tuple[str, str]]:
    names = value if isinstance(value, list) else [value]
    result = []
    for name in names:
        if not isinstance(name, str):
            raise ContractError(f"{name!r} is not a reference to a column")
        if "/" in name:
            if (long := name.lstrip("/")) not in ids:
                raise ContractError(f"{name} refers to no column of this contract")
            result.append(ids[long])
        else:
            result.append(_split(name))
    return result


def _split(name: str) -> tuple[str, str]:
    table, dot, column = name.partition(".")
    if not (table and dot and column) or "." in column:
        raise ContractError(f"{name!r}: write a column as table.column")
    return table, column


def _find(tables: dict[str, Table], name: str) -> Table:
    if name not in tables:
        raise ContractError(f"no table {name} in the contract{_did_you_mean(name, tables)}")
    return tables[name]


def _find_column(tables: dict[str, Table], table: str, column: str) -> Column:
    owner = _find(tables, table)
    found = owner.column(column)
    if found is None:
        names = [c.name for c in owner.columns]
        raise ContractError(f"no column {column} in {table}{_did_you_mean(column, names)}")
    return found


def _did_you_mean(name: str, names: Any) -> str:
    close = difflib.get_close_matches(name, list(names), n=1)
    return f". Did you mean {close[0]}?" if close else ""


def _relationship(
    tables: dict[str, Table], left: list[tuple[str, str]], right: list[tuple[str, str]]
) -> Relationship:
    if not left or len(left) != len(right):
        raise ContractError(
            f"a relationship needs as many columns on each side, not {len(left)} and {len(right)}"
        )
    for side in (left, right):
        if len({table for table, _ in side}) != 1:
            raise ContractError("each side of a relationship has to be one table")
    result = Relationship(
        left[0][0], tuple(c for _, c in left), right[0][0], tuple(c for _, c in right)
    )
    for a, b in zip(left, right, strict=True):
        types = _find_column(tables, *a).type, _find_column(tables, *b).type
        if None not in types and family(types[0]) != family(types[1]):
            raise ContractError(f"{'.'.join(a)} is {types[0]}, but {'.'.join(b)} is {types[1]}")
    if not tables[result.to_table].has_key(result.to_columns):
        raise ContractError(
            f"{', '.join(result.to_columns)} is not a key of {result.to_table}. "
            "Declare the key first: a relationship points at one row."
        )
    return result
