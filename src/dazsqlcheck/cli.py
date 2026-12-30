"""The ``dazsqlcheck`` command."""

import argparse
from collections.abc import Sequence

from dazsqlcheck import __version__


def main(argv: Sequence[str] | None = None) -> int:
    """Run the command line and return its exit status."""
    parser = argparse.ArgumentParser(
        prog="dazsqlcheck",
        description="Check the queries PySpark functions build, without Spark or the data.",
    )
    parser.add_argument("--version", action="version", version=f"dazsqlcheck {__version__}")
    parser.parse_args(argv)
    parser.print_help()
    return 0
