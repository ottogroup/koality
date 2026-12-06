# Copyright (c) 2026 koality maintainers
"""Custom exceptions for koality."""


class KoalityError(Exception):
    """Base exception class for Koality-related errors."""


class DatabaseError(KoalityError):
    """Exception raised for errors in the database operations."""


class CheckError(KoalityError):
    """A check's own error, not its query's (e.g. its value isn't a number), raised from its `_check`.

    The check is then an `ERROR` whose message says the check errored, not that its query did.
    """
