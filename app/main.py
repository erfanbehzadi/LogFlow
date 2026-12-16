from __future__ import annotations

import contextvars
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID

import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.event_schema import build_event
from app.log_publisher import RabbitMQLogPublisher

request_id_var: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="-")


class OrderCreate(BaseModel):
    customer_ref: str = Field(min_length=3, max_length=64)
    item: str = Field(min_length=2, max_length=100)
    quantity: int = Field(ge=1, le=100)
    unit_price: Decimal = Field(gt=0, le=Decimal("100000"))


class PaymentRequest(BaseModel):
    payment_method: str = Field(default="card", min_length=2, max_length=30)
    simulate_decline: bool = False


publisher = RabbitMQLogPublisher()
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://logflow:logflow_db_local_only@postgres:5432/logflow",
)


def emit_event(level: str, event_type: str, message: str, **fields: Any) -> None:
    event = build_event(
        level=level,
        event_type=event_type,
        message=message,
        request_id=request_id_var.get(),
        **fields,
    )
    print(json.dumps(event, ensure_ascii=False, default=str), flush=True)
    publisher.publish(event)


def initialize_database() -> None:
    deadline = time.monotonic() + 90
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(DATABASE_URL) as connection:
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS orders (
                        id UUID PRIMARY KEY,
                        customer_ref VARCHAR(64) NOT NULL,
                        item VARCHAR(100) NOT NULL,
                        quantity INTEGER NOT NULL CHECK (quantity > 0),
                        unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
                        status VARCHAR(20) NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """
                )
            return
        except Exception as exc:
            last_error = exc
            time.sleep(2)
    raise RuntimeError(f"PostgreSQL was not ready: {last_error}")


def order_to_dict(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "order_id": str(row["id"]),
        "customer_ref": row["customer_ref"],
        "item": row["item"],
        "quantity": row["quantity"],
        "unit_price": float(row["unit_price"]),
        "status": row["status"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


@asynccontextmanager
async def lifespan(_: FastAPI):
    initialize_database()
    emit_event("INFO", "service.started", "Order API started")
    yield
    publisher.close()


app = FastAPI(
    title="LogFlow Order API",
    description="A small order-management service used to generate structured operational logs.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def request_logging(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID", str(uuid.uuid4()))[:128]
    token = request_id_var.set(request_id)
    started = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["X-Request-ID"] = request_id
        return response
    except Exception as exc:
        emit_event(
            "ERROR",
            "http.request.exception",
            "Unhandled request exception",
            method=request.method,
            path=request.url.path,
            error_type=type(exc).__name__,
        )
        raise
    finally:
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        level = "ERROR" if status_code >= 500 else "WARNING" if status_code >= 400 else "INFO"
        emit_event(
            level,
            "http.request.completed",
            "HTTP request completed",
            method=request.method,
            path=request.url.path,
            status_code=status_code,
            duration_ms=elapsed_ms,
        )
        request_id_var.reset(token)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    emit_event(
        "WARNING",
        "http.request.validation_failed",
        "Request validation failed",
        method=request.method,
        path=request.url.path,
        validation_errors=len(exc.errors()),
    )
    return JSONResponse(status_code=422, content={"detail": exc.errors()})


@app.get("/health")
def health():
    with psycopg.connect(DATABASE_URL) as connection:
        connection.execute("SELECT 1")
    return {"status": "ok", "service": "order-api", "database": "ok"}


@app.post("/api/orders", status_code=201)
def create_order(payload: OrderCreate):
    order_id = uuid.uuid4()
    with psycopg.connect(DATABASE_URL) as connection:
        row = connection.execute(
            """
            INSERT INTO orders (id, customer_ref, item, quantity, unit_price, status)
            VALUES (%s, %s, %s, %s, %s, 'PENDING')
            RETURNING *
            """,
            (order_id, payload.customer_ref, payload.item, payload.quantity, payload.unit_price),
        ).fetchone()
        columns = [item.name for item in connection.execute("SELECT * FROM orders LIMIT 0").description]
    result = order_to_dict(dict(zip(columns, row)))
    emit_event(
        "INFO",
        "order.created",
        "Order created",
        order_id=str(order_id),
        item=payload.item,
        quantity=payload.quantity,
        total_amount=float(payload.unit_price * payload.quantity),
        order_status="PENDING",
    )
    return result


@app.get("/api/orders/{order_id}")
def get_order(order_id: UUID):
    with psycopg.connect(DATABASE_URL) as connection:
        cursor = connection.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
        row = cursor.fetchone()
        columns = [item.name for item in cursor.description]
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return order_to_dict(dict(zip(columns, row)))


@app.post("/api/orders/{order_id}/pay")
def pay_order(order_id: UUID, payload: PaymentRequest):
    with psycopg.connect(DATABASE_URL) as connection:
        cursor = connection.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
        row = cursor.fetchone()
        columns = [item.name for item in cursor.description]
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    order = dict(zip(columns, row))
    if order["status"] != "PENDING":
        emit_event(
            "WARNING",
            "payment.rejected",
            "Payment rejected because order is not pending",
            order_id=str(order_id),
            order_status=order["status"],
        )
        raise HTTPException(status_code=409, detail="Only pending orders can be paid")
    if payload.simulate_decline:
        emit_event(
            "WARNING",
            "payment.declined",
            "Payment provider declined the demo transaction",
            order_id=str(order_id),
            payment_method=payload.payment_method,
            amount=float(order["unit_price"] * order["quantity"]),
        )
        raise HTTPException(status_code=402, detail="Demo payment was declined")

    with psycopg.connect(DATABASE_URL) as connection:
        cursor = connection.execute(
            "UPDATE orders SET status = 'PAID', updated_at = NOW() WHERE id = %s RETURNING *",
            (order_id,),
        )
        updated = cursor.fetchone()
        columns = [item.name for item in cursor.description]
    emit_event(
        "INFO",
        "payment.succeeded",
        "Payment completed",
        order_id=str(order_id),
        payment_method=payload.payment_method,
        amount=float(order["unit_price"] * order["quantity"]),
        order_status="PAID",
    )
    return order_to_dict(dict(zip(columns, updated)))


@app.post("/api/orders/{order_id}/cancel")
def cancel_order(order_id: UUID):
    with psycopg.connect(DATABASE_URL) as connection:
        cursor = connection.execute("SELECT status FROM orders WHERE id = %s", (order_id,))
        row = cursor.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    if row[0] != "PENDING":
        emit_event(
            "WARNING",
            "order.cancel_rejected",
            "Cancellation rejected because order is not pending",
            order_id=str(order_id),
            order_status=row[0],
        )
        raise HTTPException(status_code=409, detail="Only pending orders can be cancelled")

    with psycopg.connect(DATABASE_URL) as connection:
        cursor = connection.execute(
            "UPDATE orders SET status = 'CANCELLED', updated_at = NOW() WHERE id = %s RETURNING *",
            (order_id,),
        )
        updated = cursor.fetchone()
        columns = [item.name for item in cursor.description]
    emit_event(
        "INFO",
        "order.cancelled",
        "Order cancelled",
        order_id=str(order_id),
        order_status="CANCELLED",
    )
    return order_to_dict(dict(zip(columns, updated)))
