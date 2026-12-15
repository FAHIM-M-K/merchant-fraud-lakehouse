"""Apply a generated operational replay to the local PostgreSQL source."""

import argparse
import hashlib
import json
import os
from datetime import date, timedelta
from pathlib import Path

import psycopg
from psycopg import sql

PRIMARY_KEYS = {
    "merchants": "merchant_id",
    "merchant_accounts": "account_id",
    "disputes": "dispute_id",
}
UPDATABLE = {
    "merchant_accounts": {"retired_at"},
    "disputes": {"status", "resolved_at", "recovered_amount_cents"},
}


def postgres_settings(env_file, database=None):
    """Read the same project-local settings used by Docker Compose."""
    values = {}
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8-sig").splitlines():
            stripped = line.strip()
            if stripped and not stripped.startswith("#"):
                name, sep, value = stripped.partition("=")
                if sep and name.strip().startswith("POSTGRES_"):
                    values[name.strip()] = value.strip()
    password = os.environ.get("POSTGRES_PASSWORD", values.get("POSTGRES_PASSWORD"))
    if not password:
        raise ValueError(
            f"POSTGRES_PASSWORD is missing from the environment and {env_file}."
        )
    return {
        "host": "127.0.0.1",
        "port": int(
            os.environ.get("POSTGRES_PORT", values.get("POSTGRES_PORT", "55432"))
        ),
        "user": os.environ.get(
            "POSTGRES_USER", values.get("POSTGRES_USER", "fraud_demo")
        ),
        "dbname": database
        or os.environ.get("POSTGRES_DB", values.get("POSTGRES_DB", "fraud_demo")),
        "password": password,
        "connect_timeout": 5,
    }


def apply_change(connection, change, dataset_id):
    table = change["table"]
    primary = PRIMARY_KEYS[table]
    row = change["row"]
    if not row[primary].startswith(dataset_id + "_"):
        raise ValueError(f"{table} change has an ID outside {dataset_id}.")
    qualified = sql.Identifier("operations", table)
    if change["op"] == "insert":
        statement = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
            qualified,
            sql.SQL(", ").join(map(sql.Identifier, row)),
            sql.SQL(", ").join(sql.Placeholder() for _ in row),
        )
        connection.execute(statement, list(row.values()))
        return
    fields = {name: value for name, value in row.items() if name != primary}
    if change["op"] != "update" or set(fields) != UPDATABLE.get(table):
        raise ValueError(f"Invalid update for {table}.")
    statement = sql.SQL("UPDATE {} SET {} WHERE {} = %s").format(
        qualified,
        sql.SQL(", ").join(
            sql.SQL("{} = %s").format(sql.Identifier(name)) for name in fields
        ),
        sql.Identifier(primary),
    )
    result = connection.execute(statement, [*fields.values(), row[primary]])
    if result.rowcount != 1:
        raise RuntimeError(f"{table} update did not match {row[primary]}.")


def load(dataset, env_file, through=None, database=None):
    manifest = json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))
    if manifest["format_version"] != 1:
        raise ValueError("Unsupported replay format.")
    dataset_id = manifest["dataset_id"]
    first = date.fromisoformat(manifest["start_date"])
    days = [date.fromisoformat(item["date"]) for item in manifest["batches"]]
    if days != [first + timedelta(days=i) for i in range(len(days))]:
        raise ValueError("Manifest dates must form one uninterrupted sequence.")
    if through and through not in days:
        raise ValueError("The requested end date is outside the manifest.")

    # A dataset's checkpoint and source records commit together.
    applied = skipped = mutations = 0
    with psycopg.connect(
        **postgres_settings(env_file, database), autocommit=True
    ) as connection:
        connection.execute(
            "SELECT pg_advisory_lock(hashtextextended(%s, 0))",
            ("merchant_risk:source_replay",),
        )
        connection.execute("CREATE SCHEMA IF NOT EXISTS simulation")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS simulation.source_replay_batches (
                dataset_id text NOT NULL,
                batch_date date NOT NULL,
                operations_sha256 text NOT NULL,
                operation_count integer NOT NULL,
                PRIMARY KEY (dataset_id, batch_date)
            )
        """)
        capturing = connection.execute(
            "SELECT to_regclass('cdc.change_log') IS NOT NULL"
        ).fetchone()[0]
        for day, batch in zip(days, manifest["batches"], strict=True):
            if through and day > through:
                break
            path = dataset / "batches" / day.isoformat() / "operational_changes.json"
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            if digest != batch["files"][path.name]:
                raise ValueError(f"Operations digest mismatch on {day}.")
            changes = json.loads(path.read_text(encoding="utf-8"))
            if len(changes) != batch["operations"]:
                raise ValueError(f"Operation count mismatch on {day}.")
            with connection.transaction():
                existing = connection.execute(
                    """
                    SELECT operations_sha256 FROM simulation.source_replay_batches
                    WHERE dataset_id = %s AND batch_date = %s
                """,
                    (dataset_id, day),
                ).fetchone()
                if existing:
                    if existing[0] != digest:
                        raise ValueError(
                            f"Dataset {dataset_id} already has different data on {day}."
                        )
                    skipped += 1
                    continue
                if capturing:
                    connection.execute(
                        """SELECT set_config('merchant_risk.dataset_id', %s, true),
                                  set_config('merchant_risk.batch_date', %s, true)""",
                        (dataset_id, day.isoformat()),
                    )
                for change in changes:
                    if capturing:
                        connection.execute(
                            "SELECT set_config('merchant_risk.source_at', %s, true)",
                            (change["at"],),
                        )
                    apply_change(connection, change, dataset_id)
                connection.execute(
                    """
                    INSERT INTO simulation.source_replay_batches
                    VALUES (%s, %s, %s, %s)
                """,
                    (dataset_id, day, digest, len(changes)),
                )
            applied += 1
            mutations += len(changes)
    return {
        "dataset": dataset_id,
        "applied_days": applied,
        "skipped_days": skipped,
        "source_changes": mutations,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--postgres-db", help="Override POSTGRES_DB")
    parser.add_argument(
        "--through", type=date.fromisoformat, help="Inclusive simulated date"
    )
    args = parser.parse_args()
    print(
        json.dumps(
            load(args.dataset, args.env_file, args.through, args.postgres_db),
            sort_keys=True,
        )
    )
