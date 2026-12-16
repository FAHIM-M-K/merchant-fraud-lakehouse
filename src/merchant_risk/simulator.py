"""Generate deterministic, daily payment batches and chronologically ordered source changes."""

import argparse
import hashlib
import json
import math
import os
import random
import re
import shutil
import tempfile
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .events import SCHEMAS, validate_batch

SALES_DAYS = 365
REPLAY_DAYS = 395
PORTFOLIOS = {"preview": 24, "development": 120, "full": 1500}
CATEGORIES = (
    ("5732", 16_000),
    ("5411", 3_500),
    ("5812", 5_000),
    ("5651", 9_000),
    ("5942", 4_500),
    ("5912", 4_000),
    ("5999", 6_000),
    ("7011", 21_000),
)


@dataclass(slots=True)
class Merchant:
    key: str
    category: str
    country: str
    daily_orders: float
    ticket: int
    onboard_day: int
    payout_schedule: str
    account: str
    shopper_pool: int
    risk_start: int | None
    risk_kind: str | None
    promo_start: int
    account_change: int | None


def write_json(path, value):
    path.write_text(
        json.dumps(value, default=lambda d: d.isoformat(), sort_keys=True, indent=2)
        + "\n",
        encoding="utf-8",
    )


def file_digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class Simulator:
    def __init__(self, seed, profile, start, dataset_id):
        self.rng = random.Random(seed)
        self.start = start
        self.dataset_id = dataset_id
        self.merchants = self.make_portfolio(PORTFOLIOS[profile])
        self.balances = defaultdict(int)
        self.due = defaultdict(list)
        self.attempts = Counter()
        self.disputed_merchants = set()
        self.totals = Counter()

    def make_portfolio(self, size):
        weights = [min(9.0, self.rng.lognormvariate(0, 1.0)) for _ in range(size)]
        scale = 11.5 * size / sum(weights)
        indices = list(range(size))
        self.rng.shuffle(indices)
        risk_merchants = set(indices[: max(4, round(size * 0.20))])
        portfolio = []
        for idx, weight in enumerate(weights):
            category, ticket = CATEGORIES[idx % len(CATEGORIES)]
            key = f"{self.dataset_id}_m{idx:04}"
            risk = idx in risk_merchants
            portfolio.append(
                Merchant(
                    key=key,
                    category=category,
                    country=self.rng.choices(["US", "CA", "GB"], weights=[82, 10, 8])[
                        0
                    ],
                    daily_orders=weight * scale,
                    ticket=round(ticket * self.rng.uniform(0.65, 1.45)),
                    onboard_day=(
                        self.rng.randrange(1, 306)
                        if self.rng.random() < 0.14
                        else -self.rng.randrange(10, 730)
                    ),
                    payout_schedule=self.rng.choice(["daily", "daily", "weekly"]),
                    account=f"{key}_a",
                    shopper_pool=max(15, round(weight * scale * 35)),
                    risk_start=self.rng.randrange(45, 340) if risk else None,
                    risk_kind=self.rng.choice(["merchant_abuse", "unauthorized_wave"])
                    if risk
                    else None,
                    promo_start=self.rng.randrange(30, 350),
                    account_change=self.rng.randrange(55, 345)
                    if self.rng.random() < 0.24
                    else None,
                )
            )
        return portfolio

    def at(self, day, hour=0, minute=0, second=0):
        return datetime.combine(
            self.start + timedelta(days=day), time(hour, minute, second), UTC
        )

    @staticmethod
    def change(table, operation, at, row):
        return {"table": table, "op": operation, "at": at, "row": row}

    @staticmethod
    def event(event_id, merchant, at, amount, **fields):
        return {
            "event_id": event_id,
            "merchant_id": merchant,
            "event_at": at,
            "available_at": at + timedelta(minutes=1),
            "amount_cents": amount,
            "currency": "USD",
            **fields,
        }

    def onboard(self, merchant, day):
        created = self.at(merchant.onboard_day)
        row = {
            "merchant_id": merchant.key,
            "merchant_name": f"Synthetic merchant {merchant.key}",
            "category_code": merchant.category,
            "merchant_country": merchant.country,
            "region": {"US": "US", "CA": "Canada", "GB": "United Kingdom"}[
                merchant.country
            ],
            "business_type": self.rng.choice(["company", "sole_proprietor"]),
            "expected_monthly_volume_cents": round(
                merchant.daily_orders * 30 * merchant.ticket
            ),
            "expected_avg_transaction_amount_cents": merchant.ticket,
            "verification_status": "verified",
            "onboarded_at": created,
            "status": "active",
            "payout_schedule": merchant.payout_schedule,
            "updated_at": created,
        }
        return [
            self.change("merchants", "insert", self.at(day), row),
            self.open_account(merchant, created, self.at(day), merchant.country),
        ]

    def open_account(self, merchant, created, at, bank_country):
        return self.change(
            "merchant_accounts",
            "insert",
            at,
            {
                "account_id": merchant.account,
                "merchant_id": merchant.key,
                "destination_token": f"token_{merchant.account}",
                "bank_country": bank_country,
                "verification_status": "verified",
                "activated_at": created,
                "retired_at": None,
            },
        )

    def rotate_account(self, merchant, day):
        at = self.at(day, 18)
        retired = self.change(
            "merchant_accounts",
            "update",
            at,
            {"account_id": merchant.account, "retired_at": at},
        )
        merchant.account = f"{merchant.key}_b"
        bank = merchant.country if self.rng.random() < 0.90 else "US"
        return [retired, self.open_account(merchant, at, at, bank)]

    def create_purchases(self, m, day, payments):
        rng = self.rng
        season = 1.0 + 0.20 * math.sin(day * math.tau / 365)
        weekday = (self.start.weekday() + day) % 7
        week_factor = 1.18 if weekday in (4, 5) else 0.96
        promo = m.promo_start <= day < m.promo_start + 6
        episode = m.risk_start is not None and m.risk_start <= day < m.risk_start + 14
        outage = 145 <= day <= 146 and m.category in {"5732", "5812"}
        mean = m.daily_orders * season * week_factor * (1.8 if promo else 1.0)
        if episode:
            mean *= 1.55 if m.risk_kind == "merchant_abuse" else 1.25
        count = max(0, round(rng.gauss(mean, math.sqrt(mean))))
        decline_prob = 0.065 + 0.21 * outage + 0.035 * promo + 0.045 * episode
        for order in range(count):
            reference = f"{m.key}_{day:03}_{order:03}"
            shopper = rng.randrange(m.shopper_pool)
            # Reuse identities within a merchant and allow some shared devices.
            device = shopper // 2 if shopper % 9 < 2 else shopper
            at = self.at(
                day, rng.randrange(8, 21), rng.randrange(60), rng.randrange(55)
            )
            amount = max(100, round(rng.lognormvariate(math.log(m.ticket), 0.45)))
            issuer = m.country if rng.random() < 0.93 else "US"
            ip = issuer if rng.random() < 0.95 else m.country
            card_type = ("credit", "debit", "prepaid")[shopper % 3]
            profile = {
                "payment_reference": reference,
                "customer_token": f"{m.key}_c{shopper}",
                "device_token": f"{m.key}_d{device}",
                "card_token": f"{m.key}_card{shopper}",
                "card_network": "visa" if shopper % 3 else "mastercard",
                "card_type": card_type,
                "issuer_country": issuer,
                "ip_country": ip,
                "channel": "web" if shopper % 3 else "app",
            }
            declined = rng.random() < decline_prob
            attempt = 0
            if declined:
                attempt_id = f"{reference}_0"
                auth_failed = rng.random() < 0.12
                payments.append(
                    self.event(
                        attempt_id,
                        m.key,
                        at,
                        amount,
                        payment_id=attempt_id,
                        status="declined",
                        authentication_status="failed"
                        if auth_failed
                        else "not_requested",
                        decline_reason="authentication_failed"
                        if auth_failed
                        else "issuer_decline",
                        **profile,
                    )
                )
                if rng.random() >= 0.53:
                    continue
                attempt = 1
                at += timedelta(seconds=5)
            payment_id = f"{reference}_{attempt}"
            payments.append(
                self.event(
                    payment_id,
                    m.key,
                    at,
                    amount,
                    payment_id=payment_id,
                    status="captured",
                    authentication_status="passed"
                    if rng.random() < 0.25
                    else "not_requested",
                    decline_reason=None,
                    **profile,
                )
            )
            self.due[day + 2].append(
                (self.at(day + 2, 9), "settlement", m.key, amount, None)
            )
            draw = rng.random()
            dispute_prob = (
                (0.12 if m.risk_kind == "merchant_abuse" else 0.075)
                if episode
                else 0.0018
            )
            if draw < dispute_prob:
                self.schedule_dispute(m, day, payment_id, amount, episode)
            elif draw < dispute_prob + (0.06 if promo else 0.027):
                refund_day = day + rng.randrange(3, 15)
                when = self.at(refund_day, 12)
                refund = self.event(
                    f"{payment_id}_refund",
                    m.key,
                    when,
                    amount,
                    refund_id=f"{payment_id}_refund",
                    payment_id=payment_id,
                    refund_type="full",
                    refund_reason="customer_return",
                )
                self.due[refund_day].append((when, "refund", m.key, -amount, refund))

    def schedule_dispute(self, m, day, payment_id, amount, episode):
        rng = self.rng
        report_day = day + rng.randrange(5, 31)
        when = self.at(report_day, 13)
        reason = (
            "unauthorized" if rng.random() < (0.87 if episode else 0.58) else "delivery"
        )
        dispute_id = f"{payment_id}_dispute"
        row = {
            "dispute_id": dispute_id,
            "merchant_id": m.key,
            "payment_id": payment_id,
            "amount_cents": amount,
            "reason": reason,
            "reason_code": "card_abuse" if reason == "unauthorized" else "not_received",
            "opened_at": self.at(report_day - rng.randrange(1, 5), 13),
            "reported_at": when,
            "status": "open",
            "resolved_at": None,
            "recovered_amount_cents": 0,
        }
        self.due[report_day].append((when, "dispute", m.key, -amount, row))
        resolve_day = report_day + rng.randrange(5, 25)
        # Keep the archived run's cutoff for old purchases, including its RNG draws.
        if day >= REPLAY_DAYS or resolve_day < REPLAY_DAYS:
            at = self.at(resolve_day, 16)
            won = rng.random() < (0.22 if episode else 0.38)
            update = {
                "dispute_id": dispute_id,
                "status": "won" if won else "lost",
                "resolved_at": at,
                "recovered_amount_cents": amount if won else 0,
            }
            self.due[resolve_day].append(
                (at, "resolution", m.key, update["recovered_amount_cents"], update)
            )

    def schedule_payout(self, merchant, day, payouts):
        amount = self.balances[merchant.key]
        # The archive ended with an observation-only day and no next-day payout.
        if amount <= 0 or day == REPLAY_DAYS - 1:
            return
        next_morning = self.at(day + 1, 7)
        if merchant.payout_schedule == "weekly" and next_morning.weekday() != 0:
            return
        key = f"{merchant.key}_payout_{day:03}"
        fields = {
            "payout_id": key,
            "account_id": merchant.account,
            "scheduled_at": next_morning,
        }
        payouts.append(
            self.event(
                f"{key}_scheduled",
                merchant.key,
                self.at(day, 21),
                amount,
                status="scheduled",
                completed_at=None,
                **fields,
            )
        )
        completed = self.event(
            f"{key}_completed",
            merchant.key,
            next_morning,
            amount,
            status="completed",
            completed_at=next_morning,
            **fields,
        )
        self.due[day + 1].append(
            (next_morning, "payout", merchant.key, -amount, completed)
        )

    def run_day(self, day):
        streams = {stream: [] for stream in SCHEMAS}
        operations = []
        opening = sum(self.balances.values())
        cash = Counter()
        for at, kind, merchant, delta, row in sorted(
            self.due.pop(day, []), key=lambda entry: entry[0]
        ):
            self.balances[merchant] += delta
            cash[kind] += delta
            if kind == "dispute":
                self.disputed_merchants.add(merchant)
                operations.append(self.change("disputes", "insert", at, row))
            elif kind == "resolution":
                operations.append(self.change("disputes", "update", at, row))
            elif kind == "refund":
                streams["refunds"].append(row)
            elif kind == "payout":
                streams["payouts"].append(row)
        for m in self.merchants:
            if day < m.onboard_day:
                continue
            if day == max(0, m.onboard_day):
                operations.extend(self.onboard(m, day))
            if m.account_change == day and day > m.onboard_day:
                operations.extend(self.rotate_account(m, day))
            if day < SALES_DAYS or day >= REPLAY_DAYS:
                self.create_purchases(m, day, streams["payments"])
            self.schedule_payout(m, day, streams["payouts"])
        closing = sum(self.balances.values())
        if opening + sum(cash.values()) != closing:
            raise RuntimeError(f"Balance failed to reconcile on day {day}")
        self.attempts.update(row["merchant_id"] for row in streams["payments"])
        self.totals.update({name: len(rows) for name, rows in streams.items()})
        return (
            streams,
            sorted(operations, key=lambda row: row["at"]),
            {
                "opening_cents": opening,
                "closing_cents": closing,
                "movements_cents": dict(cash),
                "merchants_with_negative_balance": sum(
                    x < 0 for x in self.balances.values()
                ),
            },
        )


def write_batch(directory, streams, operations, ledger):
    directory.mkdir()
    counts = {}
    for name, rows in streams.items():
        counts[name] = len(rows)
        table = pa.Table.from_pylist(rows, schema=SCHEMAS[name])
        validate_batch(name, table)
        pq.write_table(table, directory / f"{name}.parquet", compression="zstd")
    write_json(directory / "operational_changes.json", operations)
    files = {p.name: file_digest(p) for p in sorted(directory.iterdir())}
    return {
        "files": files,
        "row_counts": counts,
        "operations": len(operations),
        "balance": ledger,
    }


def write_summary(directory, sim, batches):
    attempts = sorted(sim.attempts[m.key] for m in sim.merchants)
    write_json(
        directory / "summary.json",
        {
            "merchant_count": len(sim.merchants),
            "events": dict(sim.totals),
            "merchant_attempts_p50": attempts[len(attempts) // 2],
            "merchant_attempts_p10": attempts[len(attempts) // 10],
            "merchant_attempts_p90": attempts[len(attempts) * 9 // 10],
            "merchants_with_disputes": len(sim.disputed_merchants),
            "final_balance_cents": sum(sim.balances.values()),
            "max_merchants_with_negative_balance": max(
                b["balance"]["merchants_with_negative_balance"] for b in batches
            ),
        },
    )


def generate(output: Path, seed: int, profile: str, start: date, dataset_id: str):
    if output.exists():
        raise FileExistsError(f"Target already exists: {output}")
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,35}", dataset_id):
        raise ValueError(
            "Dataset ID needs 3–36 lowercase letters, digits or underscores."
        )
    sim = Simulator(seed, profile, start, dataset_id)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=output.parent, prefix=".simulator-"
    ) as scratch:
        staged = Path(scratch) / "output"
        batches = staged / "batches"
        batches.mkdir(parents=True)
        manifest = []
        for day in range(REPLAY_DAYS):
            streams, operations, ledger = sim.run_day(day)
            batch_date = sim.at(day).date().isoformat()
            summary = write_batch(batches / batch_date, streams, operations, ledger)
            manifest.append({"date": batch_date, **summary})
        write_json(
            staged / "manifest.json",
            {
                "format_version": 1,
                "dataset_id": dataset_id,
                "seed": seed,
                "profile": profile,
                "start_date": start,
                "sales_days": SALES_DAYS,
                "batches": manifest,
            },
        )
        write_json(
            staged / "scenario_truth.json",
            [
                {
                    "merchant_id": m.key,
                    "scenario": m.risk_kind,
                    "start_date": sim.at(m.risk_start).date(),
                }
                for m in sim.merchants
                if m.risk_start is not None
            ],
        )
        write_summary(staged, sim, manifest)
        staged.rename(output)


def continue_simulation(source: Path, output: Path, through: date):
    """Replay the archive to recover simulator state and write only new days."""
    if output.exists():
        raise FileExistsError(f"Target already exists: {output}")
    source = source.resolve()
    if output.resolve().is_relative_to(source):
        raise ValueError("Choose a separate output directory outside the source dataset.")
    manifest = json.loads((source / "manifest.json").read_text(encoding="utf-8"))
    history = manifest["batches"]
    archived_days = len(history)
    if (
        manifest["format_version"] != 1
        or manifest["sales_days"] != SALES_DAYS
        or archived_days < REPLAY_DAYS
    ):
        raise ValueError("Continuation requires a complete simulation archive.")
    start = date.fromisoformat(manifest["start_date"])
    through_day = (through - start).days
    if through_day < archived_days:
        raise ValueError("--through must be later than the last archived day.")
    sim = Simulator(manifest["seed"], manifest["profile"], start, manifest["dataset_id"])
    batch_files = [f"{stream}.parquet" for stream in SCHEMAS] + [
        "operational_changes.json"
    ]

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=output.parent, prefix=".simulator-"
    ) as scratch:
        staged = Path(scratch) / "output"
        batches = staged / "batches"
        batches.mkdir(parents=True)
        for day in range(through_day + 1):
            streams, operations, ledger = sim.run_day(day)
            batch_date = sim.at(day).date().isoformat()
            destination = batches / batch_date
            if day >= archived_days:
                summary = write_batch(destination, streams, operations, ledger)
                history.append({"date": batch_date, **summary})
                continue

            archived = history[day]
            original_batch = source / "batches" / batch_date
            counts = {stream: len(rows) for stream, rows in streams.items()}
            original_operations = json.loads(
                (original_batch / "operational_changes.json").read_text(encoding="utf-8")
            )
            if (
                archived["date"] != batch_date
                or archived["row_counts"] != counts
                or archived["balance"] != ledger
                or original_operations
                != json.loads(json.dumps(operations, default=datetime.isoformat))
            ):
                raise ValueError(f"Simulation cannot reproduce archived state on {batch_date}.")

            destination.mkdir()
            for name in batch_files:
                original = original_batch / name
                if file_digest(original) != archived["files"][name]:
                    raise ValueError(f"Archived checksum mismatch: {original}")
                try:
                    os.link(original, destination / name)
                except OSError:
                    shutil.copyfile(original, destination / name)

        write_json(staged / "manifest.json", manifest)
        shutil.copyfile(source / "scenario_truth.json", staged / "scenario_truth.json")
        write_summary(staged, sim, history)
        staged.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PORTFOLIOS, default="development")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--start-date", type=date.fromisoformat, default=date(2025, 1, 1)
    )
    dataset = parser.add_mutually_exclusive_group(required=True)
    dataset.add_argument("--dataset-id")
    dataset.add_argument("--continue-from", type=Path, help="Path to the existing dataset")
    parser.add_argument("--through", type=date.fromisoformat, help="Last day of the continuation")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--postgres-db",
        help="Load operational changes into this local database after generation",
    )
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    args = parser.parse_args()
    if args.continue_from:
        if not args.through:
            parser.error("--continue-from requires --through")
        continue_simulation(args.continue_from, args.output, args.through)
    else:
        if args.through:
            parser.error("--through requires --continue-from")
        generate(args.output, args.seed, args.profile, args.start_date, args.dataset_id)
    print((args.output / "summary.json").read_text(encoding="utf-8").strip())
    if args.postgres_db:
        from .source_replay import load

        print(
            json.dumps(
                load(args.output, args.env_file, database=args.postgres_db),
                sort_keys=True,
            )
        )
