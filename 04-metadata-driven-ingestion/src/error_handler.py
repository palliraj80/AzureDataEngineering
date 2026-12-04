"""Normalized exceptions, retry classification, and restart helpers."""

import re
from typing import Dict, Iterable, Optional


class IngestionError(Exception):
    """Base framework error that always includes an operational source context."""

    def __init__(self, message: str, source_name: Optional[str] = None,
                 batch_id: Optional[str] = None):
        context = f" source={source_name}" if source_name else ""
        context += f" batch={batch_id}" if batch_id else ""
        super().__init__(f"{message}{context}".strip())
        self.source_name = source_name
        self.batch_id = batch_id


class RetryableIngestionError(IngestionError):
    """Transient source or infrastructure failure that may be retried."""


class NonRetryableIngestionError(IngestionError):
    """Permanent configuration or data contract failure."""


RETRYABLE_NAMES = (
    "timeout", "connection", "throttling", "deadlock", "unavailable",
    "temporarily", "too many requests", "socket", "broken pipe",
)


def classify_error(error: Exception) -> str:
    """Classify an exception for ADF retry policy and alert routing."""
    if isinstance(error, RetryableIngestionError):
        return "RETRYABLE"
    if isinstance(error, NonRetryableIngestionError):
        return "NON_RETRYABLE"

    text = f"{error.__class__.__name__} {str(error)}".lower()
    return "RETRYABLE" if any(token in text for token in RETRYABLE_NAMES) else "NON_RETRYABLE"


def safe_error_message(error: Exception, limit: int = 4000) -> str:
    """Sanitize and truncate operational text before persisting it."""
    message = re.sub(r"(?i)(password|secret|token)=[^;\s]+", r"\1=[REDACTED]", str(error))
    return message[:limit]


def execution_status(errors: Iterable[Exception]) -> str:
    """Summarize a batch or source result from its errors."""
    return "FAILED" if any(isinstance(error, Exception) for error in errors) else "SUCCESS"


def retry_decision(error: Exception, retry_count: int, max_retries: int) -> Dict:
    """Return a restart decision for orchestration and logging."""
    allowed = classify_error(error) == "RETRYABLE" and retry_count < max_retries
    return {"should_retry": allowed, "retry_count": retry_count + (1 if allowed else 0),
            "classification": classify_error(error)}
