"""Check the queries PySpark functions build, without Spark or access to the data."""

from importlib.metadata import version

from dazsqlcheck.check import check, infer
from dazsqlcheck.contract import Contract, load_contract
from dazsqlcheck.errors import ContractError, DazsqlcheckError, StoreError
from dazsqlcheck.init import init_contract
from dazsqlcheck.model import Column, Key, Relationship, Table
from dazsqlcheck.report import Finding, PartlyCheckedWarning, Report

__version__ = version("dazsqlcheck")

__all__ = [
    "Column",
    "Contract",
    "ContractError",
    "DazsqlcheckError",
    "Finding",
    "Key",
    "PartlyCheckedWarning",
    "Relationship",
    "Report",
    "StoreError",
    "Table",
    "__version__",
    "check",
    "infer",
    "init_contract",
    "load_contract",
]
