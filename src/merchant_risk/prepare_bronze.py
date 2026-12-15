"""Package a date range of payment files and committed PostgreSQL CDC for Bronze."""

import argparse
import json
import tempfile
from contextlib import ExitStack
from datetime import date, timedelta
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg.rows import dict_row

from .events import SCHEMAS, UTC_TIMESTAMP
from .simulator import file_digest, write_json
from .source_replay import postgres_settings

BATCH_DATE = pa.field("batch_date", pa.date32(), nullable=False)
CDC_SCHEMA = pa.schema(
    [
        pa.field("change_id", pa.int64(), nullable=False),
        pa.field("source_table", pa.string(), nullable=False),
        pa.field("record_id", pa.string(), nullable=False),
        pa.field("operation", pa.string(), nullable=False),
        pa.field("source_at", UTC_TIMESTAMP, nullable=False),
        pa.field("available_at", UTC_TIMESTAMP, nullable=False),
        pa.field("captured_at", UTC_TIMESTAMP, nullable=False),
        pa.field("before_json", pa.string()),
        pa.field("after_json", pa.string()),
        BATCH_DATE,
    ]
)
EXPORT_SCHEMAS = {
    **{name: schema.append(BATCH_DATE) for name, schema in SCHEMAS.items()},
    "postgres_cdc": CDC_SCHEMA,
}


def json_image(value):
    return (
        json.dumps(value, sort_keys=True, separators=(",", ":"))
        if value is not None
        else None
    )


def read_cdc(connection, dataset_id, day, batch, watermark):
    checkpoint = connection.execute(
        """SELECT operations_sha256, operation_count FROM simulation.source_replay_batches
           WHERE dataset_id = %s AND batch_date = %s""",
        (dataset_id, day),
    ).fetchone()
    if checkpoint != {
        "operations_sha256": batch["files"]["operational_changes.json"],
        "operation_count": batch["operations"],
    }:
        raise ValueError(f"PostgreSQL has not committed the expected replay for {day}.")

    rows = connection.execute(
        """SELECT change_id, source_table, record_id, operation, source_at,
                  available_at, captured_at, before_row, after_row, batch_date
           FROM cdc.change_log
           WHERE dataset_id = %s AND batch_date = %s AND change_id > %s
           ORDER BY change_id""",
        (dataset_id, day, watermark),
    ).fetchall()
    if len(rows) != batch["operations"]:
        raise ValueError(
            f"Expected {batch['operations']} CDC rows on {day}; found {len(rows)}."
        )
    for row in rows:
        row["before_json"] = json_image(row.pop("before_row"))
        row["after_json"] = json_image(row.pop("after_row"))
    return rows


def prepare(dataset, output, first, last, env_file, database):
    source = json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))
    if source["format_version"] != 1:
        raise ValueError("Unsupported simulation format.")
    dataset_id = source["dataset_id"]
    start = date.fromisoformat(source["start_date"])
    first = first or start
    selected = [
        (date.fromisoformat(batch["date"]), batch)
        for batch in source["batches"]
        if first.isoformat() <= batch["date"] <= last.isoformat()
    ]
    if last < first or [day for day, _ in selected] != [
        first + timedelta(days=offset) for offset in range((last - first).days + 1)
    ]:
        raise ValueError(
            "Requested range is outside the simulation or has missing dates."
        )
    release_id = f"{first.isoformat()}_{last.isoformat()}"
    destination = output / dataset_id / release_id
    if destination.exists():
        raise FileExistsError(f"Release already prepared: {destination}")

    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=destination.parent, prefix=".prepare-"
    ) as scratch:
        staged = Path(scratch) / "release"
        payload = staged / "payload"
        payload.mkdir(parents=True)
        counts = []
        with (
            psycopg.connect(
                **postgres_settings(env_file, database), row_factory=dict_row
            ) as connection,
            ExitStack() as stack,
        ):
            connection.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )
            watermark = connection.execute(
                """SELECT COALESCE(max(change_id), 0) AS last_id FROM cdc.change_log
                   WHERE dataset_id = %s AND batch_date < %s""",
                (dataset_id, first),
            ).fetchone()["last_id"]
            previous_change_id = watermark
            writers = {
                name: stack.enter_context(
                    pq.ParquetWriter(
                        payload / f"{name}.parquet", schema, compression="zstd"
                    )
                )
                for name, schema in EXPORT_SCHEMAS.items()
            }
            for day, batch in selected:
                rows = read_cdc(connection, dataset_id, day, batch, watermark)
                if rows:
                    watermark = rows[-1]["change_id"]
                    writers["postgres_cdc"].write_table(
                        pa.Table.from_pylist(rows, schema=CDC_SCHEMA)
                    )
                for name, schema in SCHEMAS.items():
                    path = dataset / "batches" / day.isoformat() / f"{name}.parquet"
                    if file_digest(path) != batch["files"][path.name]:
                        raise ValueError(f"Checksum mismatch: {path}")
                    table = pq.ParquetFile(path).read()
                    if (
                        table.schema != schema
                        or table.num_rows != batch["row_counts"][name]
                    ):
                        raise ValueError(f"Schema or row count mismatch: {path}")
                    if table.num_rows:
                        batch_days = pa.repeat(
                            pa.scalar(day, type=pa.date32()), table.num_rows
                        )
                        writers[name].write_table(
                            table.append_column(BATCH_DATE, batch_days)
                        )
                counts.append(
                    {
                        "date": day,
                        "row_counts": {
                            **batch["row_counts"],
                            "postgres_cdc": len(rows),
                        },
                    }
                )
        write_json(
            staged / "manifest.json",
            {
                "format_version": 1,
                "dataset_id": dataset_id,
                "release_id": release_id,
                "dataset_start": start,
                "first_date": first,
                "last_date": last,
                "previous_change_id": previous_change_id,
                "last_change_id": watermark,
                "days": counts,
                "files": {
                    p.name: {"bytes": p.stat().st_size, "sha256": file_digest(p)}
                    for p in sorted(payload.iterdir())
                },
            },
        )
        staged.rename(destination)
    return destination


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("--from-date", type=date.fromisoformat)
    parser.add_argument("--through", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, default=Path("data/landing"))
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--postgres-db", default="fraud_demo")
    args = parser.parse_args()
    release = prepare(
        args.dataset,
        args.output,
        args.from_date,
        args.through,
        args.env_file,
        args.postgres_db,
    )
    print(f"Prepared {release}")
