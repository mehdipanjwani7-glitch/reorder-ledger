class LedgerError(Exception):
    """The operation was not safely reconstructed."""


class InvalidMap(LedgerError):
    pass


class Conflict(LedgerError):
    pass


class Unsupported(LedgerError):
    pass
