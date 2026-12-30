"""What a contract says about its tables, without the file format it came in."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    """A column. ``type`` is a Spark SQL type, or None when the contract gives none."""

    name: str
    type: str | None
    nullable: bool = True


@dataclass(frozen=True)
class Key:
    """Columns that together identify a row.

    A strict key has no NULLs. A key that is not strict may repeat rows in which one of
    its columns is NULL, as SQL's UNIQUE allows.
    """

    columns: tuple[str, ...]
    strict: bool


@dataclass(frozen=True)
class Table:
    """A table, with every storage location it is known by."""

    name: str
    columns: tuple[Column, ...]
    keys: tuple[Key, ...] = ()
    locations: tuple[str, ...] = ()

    def column(self, name: str) -> Column | None:
        """Return the column of this name, or None."""
        return next((c for c in self.columns if c.name == name), None)

    def has_key(self, columns: tuple[str, ...]) -> bool:
        """Say whether exactly these columns, in any order, are a declared key."""
        return any(set(key.columns) == set(columns) for key in self.keys)


@dataclass(frozen=True)
class Relationship:
    """A foreign key: each row of ``table`` points at no more than one row of ``to_table``."""

    table: str
    columns: tuple[str, ...]
    to_table: str
    to_columns: tuple[str, ...]

    def __str__(self) -> str:
        pairs = (
            f"{self.table}.{a} -> {self.to_table}.{b}"
            for a, b in zip(self.columns, self.to_columns, strict=True)
        )
        return ", ".join(pairs)
