"""Stable, non-payload trace metadata for legacy and current CDC events."""

from hashlib import sha256
import re

HEX_ID = re.compile(r"[0-9A-Fa-f]{32}")


def event_trace(document):
    supplied = document.get("trace_id")
    if isinstance(supplied, str) and HEX_ID.fullmatch(supplied) and supplied != "0" * 32:
        return supplied.lower()
    identity = document.get("event_id") or document.get("_id")
    return sha256(f"clickstream-legacy:{identity}".encode()).hexdigest()[:32]
