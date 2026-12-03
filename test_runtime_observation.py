import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import runtime_observation as observation
import storage
import webapp


class RuntimeObservationTests(unittest.TestCase):
    def setUp(self):
        self.database = Path(self.enterContext(tempfile.TemporaryDirectory())) / "ops.sqlite3"
        self.enterContext(patch.object(storage, "DB", self.database))
        storage.initialize()
        self.clock = datetime(2026, 12, 3, 12, tzinfo=storage.TZ)

    def test_rolled_back_completion_does_not_count(self):
        key = ("test-runtime", "backfill", "completed")
        before = observation.COUNTERS[key]
        with self.assertRaisesRegex(ValueError, "rollback"):
            with storage.connection() as db:
                observation.record(*key, db=db)
                self.assertEqual(observation.COUNTERS[key], before)
                raise ValueError("rollback")
        self.assertEqual(observation.COUNTERS[key], before)
        with storage.connection() as db:
            observation.record(*key, db=db)
        self.assertEqual(observation.COUNTERS[key], before + 1)

    def test_runtime_endpoint_safe_counts_and_wait_reasons(self):
        with storage.connection() as db:
            for url, next_try, attempts, error in (
                ("https://example.invalid/ready?sensitive=yes", "2026-12-03T11:00:00+08:00", 0, None),
                ("https://example.invalid/retry", "2026-12-03T13:00:00+08:00", 4,
                 "验证码 https://example.invalid/secret/private"),
            ):
                db.execute("INSERT INTO detail_jobs VALUES(?,?,?,?,?,?,?,?)",
                           ("runtime", url, "{}", 0, "2026-12-03T10:00:00+08:00", next_try, attempts, error))
        entries = [("runtime", {"id": "mock"}, {"enabled": True})]
        with patch.object(webapp, "integrity_sources", return_value=entries), patch.object(webapp, "now", return_value=self.clock):
            response = TestClient(webapp.app, base_url="http://localhost").get("/api/v1/operations")
        self.assertEqual(response.status_code, 200)
        entry, = response.json()["queues"]
        self.assertEqual(entry["states"], {"ready": 1, "backoff": 1})
        self.assertEqual(entry["failure_categories"], {"verification": 1})
        self.assertEqual(entry["work_evidence"], {"body_not_verified": 2})
        self.assertEqual(entry["oldest_seconds"], 7200)
        self.assertNotIn("private", response.text)
        self.assertNotIn("sensitive", response.text)

    def test_attachment_queue_separates_body_verified_and_stale_manifest(self):
        item = dict(url="https://example.invalid/body", title="消防采购", kind="招标", buyer="采购人",
                    region="浙江", published="2026-12-03T10:00:00+08:00", fetched_at="2026-12-03T11:00:00+08:00")
        with storage.connection() as db:
            storage.ingest(db, item, "example", silent=True)
            for key, fetched in (("current", item["fetched_at"]), ("stale", item["published"])):
                payload = storage.encode(dict(attachment_check=True, fetched_at=fetched, published=item["published"]))
                db.execute("INSERT INTO detail_jobs VALUES(?,?,?,?,?,?,0,NULL)",
                           (key, item["url"], payload, 2, item["published"], item["published"]))
        with storage.connection(read_only=True) as db:
            source = {"id": "example"}
            output = observation.readonly_snapshot(db, [("current", source, True), ("stale", source, True)],
                                                  self.clock, False, 80)
        states = {row["channel"]: row["work_evidence"] for row in output["queues"]}
        self.assertEqual(states, {"current": {"body_saved_key_fields_pending": 1},
                                  "stale": {"obsolete_attachment": 1}})

    def test_backfill_restrictions_are_distinct_from_due_and_retreat(self):
        job = dict(id=3, channel="a", next_try="2026-12-03T11:00:00+08:00")
        instant = self.clock.isoformat()
        classify = observation.backfill_state
        self.assertEqual(classify(job, "fj-cg", True, True, {}, {}, instant, 80), "verification")
        self.assertEqual(classify(job, "source", True, False, {"a": 80}, {}, instant, 80), "history_threshold")
        self.assertEqual(classify(job, "source", True, False, {}, {"source": 1}, instant, 80), "same_source")
        self.assertEqual(classify(job, "source", True, False, {}, {"source": 3}, instant, 80), "running")
        self.assertEqual(classify(job, "source", True, False, {}, {"x": 1, "y": 2}, instant, 80), "global_slots")

    def test_rollup_keeps_measurement_separate_from_receipt(self):
        with (patch.object(observation, "COUNTERS", observation.Counter()),
              patch.object(observation, "LAST_FLUSH", 0), patch.object(observation, "LAST_CPU", 0),
              patch.object(observation, "LAST_ROLLUP", None), self.assertLogs("monitor", "INFO") as logs):
            observation.latency("飞书", "event_to_receipt", "2026-12-03T11:00:00+08:00",
                                "2026-12-03T11:00:10+08:00")
            observation.flush(self.database, moment=300)
            result = json.loads(logs.output[0].split("运行观测 ", 1)[1])
        self.assertEqual(result["counts"], [
            {"channel": "飞书", "phase": "event_to_receipt", "action": "bucket_le_30s", "count": 1}])
        self.assertGreater(result["database_bytes"], 0)
