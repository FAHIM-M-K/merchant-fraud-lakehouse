"""USD event contracts. All timestamps represent UTC instants."""

import pyarrow as pa
import pyarrow.compute as pc

UTC_TIMESTAMP = pa.timestamp("us", tz="UTC")


def event_schema(**fields):
    columns = {
        "event_id": pa.string(),
        "merchant_id": pa.string(),
        "event_at": UTC_TIMESTAMP,
        "available_at": UTC_TIMESTAMP,
        "amount_cents": pa.int64(),
        "currency": pa.string(),
        **fields,
    }
    return pa.schema(
        [pa.field(name, kind, nullable=False) for name, kind in columns.items()]
    )


# Each retry has its own payment_id and shares the payment_reference.
PAYMENTS = event_schema(
    payment_id=pa.string(),
    payment_reference=pa.string(),
    card_token=pa.string(),
    customer_token=pa.string(),
    device_token=pa.string(),
    card_network=pa.string(),
    card_type=pa.string(),
    issuer_country=pa.string(),
    ip_country=pa.string(),
    channel=pa.string(),
    authentication_status=pa.string(),
    status=pa.string(),
).append(pa.field("decline_reason", pa.string()))

REFUNDS = event_schema(
    refund_id=pa.string(),
    payment_id=pa.string(),
    refund_reason=pa.string(),
    refund_type=pa.string(),
)
PAYOUTS = event_schema(
    payout_id=pa.string(),
    account_id=pa.string(),
    status=pa.string(),
    scheduled_at=UTC_TIMESTAMP,
).append(pa.field("completed_at", UTC_TIMESTAMP))

SCHEMAS = {"payments": PAYMENTS, "refunds": REFUNDS, "payouts": PAYOUTS}


def require_values(batch, field, allowed):
    if not set(batch[field].unique().to_pylist()) <= allowed:
        raise ValueError(f"Invalid {field}")


def validate_batch(stream: str, batch: pa.Table) -> None:
    """Validate one file. Silver reconciles references across files."""
    schema = SCHEMAS[stream]
    if batch.schema != schema:
        raise ValueError(f"Unexpected {stream} schema")
    for field in schema:
        column = batch[field.name]
        if not field.nullable and column.null_count:
            raise ValueError(f"Missing {field.name}")
        if (
            pa.types.is_string(field.type)
            and pc.any(pc.equal(pc.utf8_trim_whitespace(column), "")).as_py()
        ):
            raise ValueError(f"Empty {field.name}")

    business_key = {"payments": "payment_id", "refunds": "refund_id", "payouts": None}[
        stream
    ]
    for key in ("event_id", business_key):
        if key and pc.count_distinct(batch[key]).as_py() != batch.num_rows:
            raise ValueError(f"Duplicate {key}")
    if pc.any(pc.less_equal(batch["amount_cents"], 0)).as_py():
        raise ValueError("Expected positive amount_cents")
    require_values(batch, "currency", {"USD"})
    if pc.any(pc.less(batch["available_at"], batch["event_at"])).as_py():
        raise ValueError("Availability precedes event")

    if stream == "payments":
        require_values(batch, "status", {"captured", "declined"})
        require_values(batch, "card_type", {"credit", "debit", "prepaid"})
        require_values(
            batch, "authentication_status", {"passed", "failed", "not_requested"}
        )
        for field in ("issuer_country", "ip_country"):
            if pc.any(
                pc.invert(pc.match_substring_regex(batch[field], "^[A-Z]{2}$"))
            ).as_py():
                raise ValueError(f"Invalid {field}")
        declined = pc.equal(batch["status"], "declined")
        if pc.any(pc.not_equal(declined, pc.is_valid(batch["decline_reason"]))).as_py():
            raise ValueError("Only declines require a reason")
        failed = pc.equal(batch["authentication_status"], "failed")
        if pc.any(pc.and_(failed, pc.invert(declined))).as_py():
            raise ValueError("Failed authentication on a capture")
        captures = batch.filter(pc.invert(declined))
        if (
            captures.group_by(["merchant_id", "payment_reference"])
            .aggregate([])
            .num_rows
            != captures.num_rows
        ):
            raise ValueError("Multiple captures for one payment reference")
    elif stream == "refunds":
        require_values(batch, "refund_type", {"full"})
    else:
        require_values(batch, "status", {"scheduled", "completed"})
        if (
            batch.group_by(["payout_id", "status"]).aggregate([]).num_rows
            != batch.num_rows
        ):
            raise ValueError("Duplicate payout stage")
        completed = pc.equal(batch["status"], "completed")
        if pc.any(pc.not_equal(completed, pc.is_valid(batch["completed_at"]))).as_py():
            raise ValueError("Completion timestamp inconsistent with payout status")
        if pc.any(pc.not_equal(batch["completed_at"], batch["event_at"])).as_py():
            raise ValueError("Completion event must use actual completion time")
        if pc.any(pc.less(batch["completed_at"], batch["scheduled_at"])).as_py():
            raise ValueError("Payout completed before scheduled time")
        if pc.any(
            pc.and_(
                pc.invert(completed),
                pc.greater(batch["event_at"], batch["scheduled_at"]),
            )
        ).as_py():
            raise ValueError("Payout scheduled in the past")
