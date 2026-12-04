"""Normalized framework exceptions and retry classification."""


class IngestionError(Exception):
    pass


class RetryableIngestionError(IngestionError):
    pass


class NonRetryableIngestionError(IngestionError):
    pass


def classify_error(error: Exception) -> str:
    """Return a simple retry class for orchestration and alerting."""
    retryable_names = ("Timeout", "Connection", "Throttling", "Deadlock", "Unavailable")
    if isinstance(error, RetryableIngestionError):
        return "RETRYABLE"
    if any(name.lower() in error.__class__.__name__.lower() for name in retryable_names):
        return "RETRYABLE"
    return "NON_RETRYABLE"
