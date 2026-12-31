"""The ``dazsqlcheck`` command."""

import argparse
import os
import sys
from collections.abc import Sequence

from dazsqlcheck import __version__
from dazsqlcheck.check import infer
from dazsqlcheck.contract import Contract, describe, load_contract
from dazsqlcheck.errors import DazsqlcheckError
from dazsqlcheck.init import compare_contract, init_contract, name_tables, suggest
from dazsqlcheck.verify import SAMPLE, Evidence, try_candidates, verify_contract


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
            "Reads the Delta logs, and no rows without --test-keys. For Azure it uses the AZURE_ "
            "environment variables, or else the sign-in of the Azure CLI."
        ),
    )
    init.add_argument(
        "tables",
        nargs="*",
        metavar="[NAME=]PATH",
        help="a Delta table, such as abfss://container@account.dfs.core.windows.net/gold/orders. "
        "Without any, those that the contract has",
    )
    init.add_argument("-o", "--output", required=True, metavar="FILE", help="the contract file")
    init.add_argument(
        "--diff",
        action="store_true",
        help="only compare: write nothing, and exit with 1 if a table differs",
    )
    init.add_argument(
        "--reader",
        metavar="MODULE.FUNCTION",
        help="open the tables with this function of your library, in a Spark session, and give "
        "its names for them in place of paths",
    )
    init.add_argument(
        "--test-keys",
        action="store_true",
        help="test likely keys and relationships on the rows, and ask which to declare",
    )
    _add_sample(init)
    verify = commands.add_parser(
        "verify",
        help="test the declared keys and relationships on the data",
        description=(
            "Test the keys, relationships and required columns of a contract on the stored rows, "
            "and record the date in the contract if all of them hold. Reads those columns whole. "
            "Exits with 1 if one fails or cannot be tested."
        ),
    )
    verify.add_argument(
        "tables",
        nargs="*",
        metavar="NAME=PATH",
        help="where to read a table, if not at its first location in the contract",
    )
    verify.add_argument("-c", "--contract", required=True, metavar="FILE", help="the contract file")
    verify.add_argument(
        "--allow-orphans",
        action="store_true",
        help="accept rows that point at no row, unless all of a table do",
    )
    _add_sample(verify)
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
        if arguments.command == "verify":
            return _verify(arguments)
        return _init(arguments)
    except (DazsqlcheckError, OSError, ValueError) as error:
        print(f"dazsqlcheck: {error}", file=sys.stderr)
        return 2


def _add_sample(command: argparse.ArgumentParser) -> None:
    command.add_argument(
        "--sample",
        type=int,
        nargs="?",
        const=SAMPLE,
        metavar="ROWS",
        help=f"read only so many rows of a table ({SAMPLE:,} if not said). This can refute a key, "
        "and never confirms one",
    )


def _pairs(arguments: Sequence[str], form: str) -> dict[str, str]:
    pairs = [text.partition("=") for text in arguments]
    if wrong := ["".join(pair) for pair in pairs if not (pair[0] and pair[2])]:
        raise ValueError(f"write a table as {form}, not {wrong[0]!r}")
    return {name: value for name, _, value in pairs}


def _find_modules_here() -> None:
    if (here := os.getcwd()) not in sys.path:
        sys.path.insert(0, here)


def _infer(arguments: argparse.Namespace) -> int:
    bindings = _pairs(arguments.tables, "PARAMETER=TABLE")
    _find_modules_here()
    contract = load_contract(arguments.contract)
    table, report = infer(arguments.function, contract, arguments.name, **bindings)
    if report.findings or table is None:
        print(report, file=sys.stderr)
    if table is None:
        return 1
    print(describe(table), end="")
    return 0


def _init(arguments: argparse.Namespace) -> int:
    if arguments.sample is not None and not arguments.test_keys:
        raise ValueError("--sample goes with --test-keys")
    if arguments.reader:
        _find_modules_here()
    tables, output = name_tables(arguments.tables), arguments.output
    if arguments.diff:
        if arguments.test_keys:
            raise ValueError("--diff only compares columns: use `verify` to test keys")
        differences = compare_contract(output, tables, reader=arguments.reader)
        print("\n".join(differences) or "no difference")
        return 1 if differences else 0
    contract, changes = init_contract(tables, output, reader=arguments.reader)
    print("\n".join(changes) if changes else "nothing changed")
    if changes:
        print(f"wrote {output}")
    if arguments.test_keys:
        _choose(contract, arguments.sample)
    elif calls := suggest(contract):
        print("\nPossible keys and relationships, guessed from names alone. Check before use:\n")
        print("\n".join(calls))
    return 0


def _choose(contract: Contract, sample: int | None) -> None:
    """Show what the rows say of each candidate, and declare those that are accepted."""
    found = try_candidates(contract, sample=sample)
    if not found:
        print("\nNo column name suggests a key or a relationship.")
        return
    print("\nPossible keys and relationships, guessed from names and tested on the rows:\n")
    _show(found, sample)
    # Orphans do not rule a relationship out: that is for a person to say.
    possible = [item for item in found if item.verdict in ("holds", "not refuted") or item.partly]
    if not possible:
        return
    if not sys.stdin.isatty():
        print("\nNothing was declared. To do so:\n")
        print("\n".join(item.call for item in possible))
        return
    print()
    accepted = 0
    for item in possible:
        link = item.link
        if link and not contract.table(link.to_table).has_key(link.to_columns):
            continue  # its key was turned down
        if input(f"Declare {item.about}? [y/N] ").strip().lower() not in ("y", "yes"):
            continue
        if link:
            contract.relate(
                [f"{link.table}.{name}" for name in link.columns],
                [f"{link.to_table}.{name}" for name in link.to_columns],
            )
        else:
            contract.set_key(item.table, *item.columns)
        accepted += 1
    if accepted:
        contract.save()
        print(f"wrote {contract.path}")


def _verify(arguments: argparse.Namespace) -> int:
    locations = _pairs(arguments.tables, "NAME=PATH")
    contract, found = verify_contract(
        arguments.contract,
        locations,
        sample=arguments.sample,
        allow_orphans=arguments.allow_orphans,
    )
    _show(found, arguments.sample)
    for name, table in contract.tables.items():
        if name not in locations and len(table.locations) > 1:
            first, *others = table.locations
            print(f"{name} was read at {first}, and not at {', '.join(others)}")
    bad = sum(item.verdict in ("fails", "not tested") for item in found)
    if bad:
        print(f"{bad} of {len(found)} failed or could not be tested")
        return 1
    if arguments.sample is None:
        print(f"all {len(found)} hold: recorded in {arguments.contract}")
    return 0


def _show(found: Sequence[Evidence], sample: int | None) -> None:
    print("\n".join(map(str, found)))
    if sample is not None:
        print("Only a sample was read: a sample cannot show that a key holds.")
