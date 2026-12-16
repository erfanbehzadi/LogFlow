from app.event_schema import build_event, validate_event_shape


def test_build_event_contains_required_fields():
    event = build_event(
        level="info",
        event_type="order.created",
        message="Order created",
        order_id="demo-order-1",
    )

    valid, error = validate_event_shape(event)

    assert valid is True
    assert error is None
    assert event["service"] == "order-api"
    assert event["level"] == "INFO"
    assert event["order_id"] == "demo-order-1"
    assert event["event_id"]
    assert event["request_id"]


def test_event_without_required_field_is_rejected():
    valid, error = validate_event_shape(
        {
            "timestamp": "2026-12-17T00:00:00Z",
            "service": "order-api",
            "level": "INFO",
            "message": "message without event_type",
        }
    )

    assert valid is False
    assert "event_type" in error


def test_non_object_payload_is_rejected():
    valid, error = validate_event_shape(["not", "an", "object"])

    assert valid is False
    assert error == "event must be a JSON object"
