import ast
import hashlib
import json
import re
import unittest
from collections import Counter
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory


def notebook_functions(path, names, **context):
    """Load pure functions without starting the notebook's Spark job."""
    path = Path(__file__).resolve().parents[1] / path
    source = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    selected = [
        node
        for node in source.body
        if isinstance(node, ast.FunctionDef) and node.name in names
    ]
    exec(compile(ast.Module(body=selected, type_ignores=[]), str(path), "exec"), context)
    return tuple(context[name] for name in names)


class PipelineChecks(unittest.TestCase):
    def test_bronze_resumes_at_first_published_uncommitted_release(self):
        streams = ("payments", "refunds", "payouts", "postgres_cdc")
        pending_releases, read_manifest = notebook_functions(
            "notebooks/bronze/ingest_bronze.py",
            ("pending_releases", "read_manifest"),
            streams=streams,
            date=date,
            timedelta=timedelta,
            re=re,
            json=json,
            hashlib=hashlib,
        )
        with TemporaryDirectory() as directory:
            root = Path(directory)
            dataset = root / "merchant_check"
            completed = dataset / "2026-02-12_2026-02-12"
            interrupted = dataset / "2026-02-13_2026-02-13"
            unpublished = dataset / "2026-02-14_2026-02-14"
            completed.mkdir(parents=True)
            interrupted.mkdir()
            unpublished.mkdir()
            (completed / "manifest.json").touch()
            cutoff = date(2026, 2, 13)
            counts = dict.fromkeys(streams, 0) | {"postgres_cdc": 2}
            manifest = {
                "format_version": 1,
                "dataset_id": dataset.name,
                "release_id": interrupted.name,
                "dataset_start": "2026-02-12",
                "first_date": cutoff.isoformat(),
                "last_date": cutoff.isoformat(),
                "previous_change_id": 10,
                "last_change_id": 12,
                "days": [{"date": cutoff.isoformat(), "row_counts": counts}],
                "files": dict.fromkeys(f"{stream}.parquet" for stream in streams),
            }
            (interrupted / "manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )

            self.assertEqual(
                list(pending_releases(root, {(dataset.name, completed.name)})),
                [interrupted],
            )
            _, _, expected = read_manifest(interrupted, (cutoff, 10))
            self.assertEqual(expected[("postgres_cdc", cutoff)], 2)
            with self.assertRaisesRegex(ValueError, "after CDC ID 11"):
                read_manifest(interrupted, (cutoff, 11))

    def test_scoring_keeps_review_limit_and_inclusive_cooldown(self):
        (rank_queue,) = notebook_functions(
            "notebooks/ml/score_merchant_reviews.py", ("rank_queue",)
        )
        prior_review = date(2026, 2, 13)
        boundary = prior_review + timedelta(days=30)
        next_day = boundary + timedelta(days=1)
        history = {"repeat": prior_review}
        ranked = list(
            rank_queue(
                [
                    (boundary, "repeat"),
                    (boundary, "fresh"),
                    (boundary, "overflow"),
                    (next_day, "repeat"),
                ],
                history,
                limit=1,
                cooldown=30,
            )
        )
        self.assertEqual(
            ranked,
            [(None, False, True), (1, True, False), (2, False, False), (1, True, False)],
        )
        self.assertEqual(history, {"repeat": next_day, "fresh": boundary})

    def test_review_capacity_replays_its_own_cooldowns(self):
        (review_indices,) = notebook_functions(
            "notebooks/ml/train_merchant_risk_models.py",
            ("review_indices",),
            Counter=Counter,
            REVIEW_LIMIT=10,
            COOLDOWN_DAYS=30,
        )
        day = date(2026, 2, 13)
        tomorrow = day + timedelta(days=1)
        rows = [(0, day, "a"), (1, day, "b"), (2, tomorrow, "b"), (3, tomorrow, "c")]
        self.assertEqual(list(review_indices(rows, 1)), [0, 2])
        self.assertEqual(list(review_indices(rows, 2)), [0, 1, 3])
        self.assertEqual(list(review_indices(rows)), [0, 1, 3])
