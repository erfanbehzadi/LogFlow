from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

REQUIRED_EVENT_FIELDS = ("timestamp", "service", "level", "event_type", "message")


def build_event(
    *,
    level: str,
    event_type: str,
    message: str,
    service: str = "order-api",
    request_id: str | None = None,
    **fields: Any,
) -> dict[str, Any]:
    """Build the small, consistent JSON envelope sent through RabbitMQ."""
    event: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event_id": str(uuid4()),
        "service": service,
        "environment": "demo",
        "level": level.upper(),
        "event_type": event_type,
        "message": message,
        "request_id": request_id or str(uuid4()),
    }
    event.update(fields)
    return event


def validate_event_shape(event: Any) -> tuple[bool, str | None]:
    if not isinstance(event, dict):
        return False, "event must be a JSON object"

    missing = [field for field in REQUIRED_EVENT_FIELDS if field not in event]
    if missing:
        return False, "missing required fields: " + ", ".join(missing)

    for field in REQUIRED_EVENT_FIELDS:
        if not isinstance(event[field], str) or not event[field].strip():
            return False, f"field '{field}' must be a non-empty string"

    return True, None
