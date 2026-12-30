"""The errors this package raises on purpose."""


class DazsqlcheckError(Exception):
    """Base class of every error this package raises on purpose."""


class ContractError(DazsqlcheckError, ValueError):
    """The contract file, or a change to it, is not valid."""


class StoreError(DazsqlcheckError, RuntimeError):
    """The schema of a stored table could not be read."""
