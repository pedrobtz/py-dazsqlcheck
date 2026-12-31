"""The ``dazsqlcheck`` command."""

import argparse
import os
import sys
from collections.abc import Sequence

from dazsqlcheck import __version__
from dazsqlcheck.check import infer
from dazsqlcheck.contract import describe, load_contract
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
    shape = commands.add_parser(
        "infer",
        help="print the columns, types and key of what a function returns",
        description=(
            "Print what a function returns as an entry for the schema of a contract, to read, "
            "correct and add to it. The function runs on empty tables, as in a check."
        ),
    )
    shape.add_argument("function", metavar="MODULE:FUNCTION")
    shape.add_argument(
        "tables",
        nargs="*",
        metavar="PARAMETER=TABLE",
        help="the table of a parameter, or another MODULE:FUNCTION whose result it takes",
    )
    shape.add_argument("-c", "--contract", required=True, metavar="FILE", help="the contract file")
    shape.add_argument("--name", help="what to call the result, if not as the function")
    arguments = parser.parse_args(argv)
    if arguments.command is None:
        parser.print_help()
        return 0
    try:
        if arguments.command == "infer":
            return _infer(arguments)
        return _init(arguments.tables, arguments.output)
    except (DazsqlcheckError, OSError, ValueError) as error:
        print(f"dazsqlcheck: {error}", file=sys.stderr)
        return 2


def _infer(arguments: argparse.Namespace) -> int:
    bindings = dict(text.partition("=")[::2] for text in arguments.tables)
    if wrong := [name for name, table in bindings.items() if not (name and table)]:
        raise ValueError(f"write a table as PARAMETER=TABLE, not {wrong[0]!r}")
    if (here := os.getcwd()) not in sys.path:
        sys.path.insert(0, here)
    contract = load_contract(arguments.contract)
    table, report = infer(arguments.function, contract, arguments.name, **bindings)
    if report.findings or table is None:
        print(report, file=sys.stderr)
    if table is None:
        return 1
    print(describe(table), end="")
    return 0


def _init(tables: Sequence[str], output: str) -> int:
    contract, changes = init_contract(name_tables(tables), output)
    print("\n".join(changes) if changes else "nothing changed")
    if changes:
        print(f"wrote {output}")
    if calls := suggest(contract):
        print("\nPossible keys and relationships, guessed from names alone. Check before use:\n")
        print("\n".join(calls))
    return 0
