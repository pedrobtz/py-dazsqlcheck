"""The ``dazsqlcheck`` command."""

import argparse
import sys
from collections.abc import Sequence

from dazsqlcheck import __version__
from dazsqlcheck.errors import DazsqlcheckError
from dazsqlcheck.init import init_contract, name_tables, suggest


def main(argv: Sequence[str] | None = None) -> int:
    """Run the command line and return its exit status."""
    parser = argparse.ArgumentParser(
        prog="dazsqlcheck",
        description="Check the queries PySpark functions build, without Spark or the data.",
    )
    parser.add_argument("--version", action="version", version=f"dazsqlcheck {__version__}")
    commands = parser.add_subparsers(dest="command", metavar="COMMAND")
    init = commands.add_parser(
        "init",
        help="copy the schemas of Delta tables into a contract",
        description=(
            "Copy the schemas of Delta tables into an ODCS contract, or bring one up to date. "
            "Reads the Delta logs and no rows. For Azure it uses the AZURE_ environment "
            "variables, or else the sign-in of the Azure CLI."
        ),
    )
    init.add_argument(
        "tables",
        nargs="+",
        metavar="[NAME=]PATH",
        help="a Delta table, such as abfss://container@account.dfs.core.windows.net/gold/orders",
    )
    init.add_argument("-o", "--output", required=True, metavar="FILE", help="the contract file")
    arguments = parser.parse_args(argv)
    if arguments.command is None:
        parser.print_help()
        return 0
    try:
        return _init(arguments.tables, arguments.output)
    except (DazsqlcheckError, OSError) as error:
        print(f"dazsqlcheck: {error}", file=sys.stderr)
        return 2


def _init(tables: Sequence[str], output: str) -> int:
    contract, changes = init_contract(name_tables(tables), output)
    print("\n".join(changes) if changes else "nothing changed")
    if changes:
        print(f"wrote {output}")
    if calls := suggest(contract):
        print("\nPossible keys and relationships, guessed from names alone. Check before use:\n")
        print("\n".join(calls))
    return 0
