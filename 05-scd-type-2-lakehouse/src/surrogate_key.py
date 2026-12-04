"""Deterministic surrogate-key generation for SCD dimensions."""

import hashlib
from typing import Dict


SURROGATE_KEY_SEPARATOR = "|"


def generate_surrogate_key(customer_id, effective_start_date, attribute_hash,
                           salt: str = "customer-scd2") -> str:
    """Create a deterministic, traceable surrogate key.

    The key is stable across reruns and changes whenever a customer version
    either starts on a different date or has a different attribute hash.
    """
    natural_key = SURROGATE_KEY_SEPARATOR.join([
        str(customer_id), str(effective_start_date), str(attribute_hash), str(salt)
    ])
    return hashlib.sha256(natural_key.encode("utf-8")).hexdigest()[:32]


def enrich_surrogate_key(record: Dict, salt: str = "customer-scd2") -> Dict:
    """Copy a version record and add its stable surrogate key."""
    result = dict(record)
    result["customer_key"] = generate_surrogate_key(
        record["customer_id"], record["effective_start_date"],
        record["attribute_hash"], salt
    )
    return result
