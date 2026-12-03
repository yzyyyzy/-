import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

import coverage_audit as audit
import dated_scan as scan
import monitor
import storage
import webapp


KEY = "zj-cg-notice"


class ShadowCoverageTests(unittest.TestCase):
    def setUp(self):
        file = Path(self.enterContext(tempfile.TemporaryDirectory())) / "shadow.sqlite3"
        self.enterContext(patch.object(storage, "DB", file))
        self.clock = datetime(2026, 12, 3, 12, tzinfo=storage.TZ)
        self.start = scan.day_start(self.clock.date())
        self.enterContext(patch.object(webapp, "now", return_value=self.clock))
        self.entries = list(monitor.source_list())
        self.channel = next(channel for key, _, channel in self.entries if key == KEY)
        self.query = (KEY, self.start.date().isoformat(), scan.fingerprint(self.channel))
        storage.initialize()
        self.client = TestClient(webapp.app, base_url="http://localhost")
        self.addCleanup(self.client.close)

    def interval(self, lower, upper):
        return scan.interval(self.start + timedelta(hours=lower), self.start + timedelta(hours=upper))

    def proof(self, db, generation, lower, upper, *, invalidated=False):
        left, end = scan.covered_range(self.interval(lower, upper))
        bounds = tuple(map(scan.format_bound, (left, end - scan.TICK, self.clock)))
        db.execute("INSERT INTO dated_list_coverage VALUES(?,?,?,?,?,?,1,?,'last_page')",
                   (*self.query, generation, *bounds))
        if invalidated:
            db.execute("INSERT INTO dated_coverage_invalidations VALUES(?,?,?,?,?,?,?,'fixture',NULL)",
                       (*self.query, generation, *bounds))

    def job(self, db, channel, lower, upper, *, repair=None, defer=False):
        left, right = scan.covered_range(self.interval(lower, upper))
        return db.execute("""INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
                             VALUES(?,?,?,1,?,?)""",
                          (channel, scan.format_bound(left), scan.format_bound(right - scan.TICK),
                           json.dumps({"coverage_repair": repair}) if repair else "{}",
                           storage.stamp(self.clock + timedelta(hours=int(defer))))).lastrowid

    def get(self, key=KEY):
        result = self.client.get(f"/api/v1/integrity/{key}", params={"date": self.start.date().isoformat()})
        self.assertEqual(result.status_code, 200, result.text)
        return result.json()["shadow"]

    def test_effective_invalid_and_compatible_unions_are_independent(self):
        with storage.connection() as db:
            self.proof(db, 1, 0, 6)
            self.proof(db, 2, 6, 8, invalidated=True)
            first = self.job(db, KEY, -4, 10)
            self.job(db, KEY, 7, 11, defer=True)
            self.job(db, KEY, 8, 16, repair="obsolete-query")
            db.execute("INSERT INTO dated_job_days VALUES(?,?,?,?,?,?)",
                       (first, self.query[1], self.query[2], 1, 2,
                        scan.format_bound(self.start + timedelta(hours=7) - scan.TICK)))
        result = self.get()
        self.assertEqual(result["target"], self.interval(0, 12))
        self.assertEqual(result["effective_coverage"], [self.interval(0, 6)])
        self.assertEqual(result["invalidated_coverage"], [self.interval(6, 8)])
        self.assertEqual(result["unproven"], [self.interval(6, 12)])
        self.assertEqual(result["known_gaps"], [self.interval(6, 11)])
        self.assertEqual(result["evidence_insufficient"], [self.interval(11, 12)])
        self.assertEqual(result["raw_window_count"], 3)
        self.assertEqual(result["raw_window_union"], [self.interval(0, 12)])
        self.assertEqual(result["compatible_tasks"]["count"], 2)
        self.assertEqual(result["compatible_tasks"]["by_state"], {"ready": 1, "backoff": 1})
        self.assertEqual(result["compatible_tasks"]["responsible"], [self.interval(7, 11)])
        self.assertEqual(result["compatible_tasks"]["with_saved_progress"], [self.interval(7, 10)])
        self.assertEqual(result["without_compatible_task"], [self.interval(6, 7), self.interval(11, 12)])
        with storage.connection(read_only=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 3)

    def test_fingerprint_change_does_not_credit_old_work_and_pause_is_visible(self):
        with storage.connection() as db:
            self.proof(db, 1, 0, 6)
            self.job(db, KEY, 1, 8, repair=self.query[2])
            self.job(db, KEY, 3, 10)
        selected_key, source, original = next(entry for entry in self.entries if entry[0] == KEY)
        channel = dict(original, code="alternate-query", enabled=False)
        self.assertNotEqual(scan.fingerprint(channel), self.query[2])
        with patch.object(webapp, "integrity_sources", return_value=[(selected_key, source, channel)]):
            result = self.get()
        self.assertEqual(result["effective_coverage"], [])
        self.assertEqual(result["raw_window_count"], 2)
        self.assertEqual(result["compatible_tasks"]["by_state"], {"paused": 1})

    def test_confirmed_list_separate_from_body_and_fields(self):
        publication = scan.format_bound(self.start + timedelta(hours=2))
        members = [dict(url=f"https://example.invalid/?articleId={key}", published=publication)
                   for key in ("body", "pending")]
        with storage.connection() as db:
            self.proof(db, 1, 0, 12)
            db.execute("""INSERT INTO dated_scan_rounds(channel,day,fingerprint,generation,started_at,
                confirmed_page,reported_total,result) VALUES(?,?,?,1,?,1,2,'complete')""",
                       (*self.query, publication))
            audit.snapshot_membership(db, self.query, 1, storage.stamp(self.clock), members)
            storage.ingest(db, dict(members[0], title="消防采购", kind="招标", buyer="单位", region="浙江",
                                    budget=None, deadline=None), "zj-cg", silent=True)
            db.execute("""INSERT INTO detail_jobs(channel,url,data,priority,first_found,next_try)
                          VALUES(?,?,?,0,?,?)""",
                       (KEY, members[1]["url"], json.dumps(members[1]), publication, publication))
        result = self.get()
        self.assertEqual(result["effective_coverage"], [self.interval(0, 12)])
        stages = result["stages"]
        self.assertEqual((stages["candidates"], stages["body"]["ingested"], stages["body"]["pending"]), (2, 1, 1))
        self.assertEqual(stages["fields"]["key_fields_missing"], 1)
        self.assertEqual(stages["fields"]["body_not_ingested"], 1)

    def test_ordinary_manual_verification_cannot_become_coverage(self):
        key = "fj-cg-notice"
        with storage.connection() as db:
            self.job(db, key, -1, 12)
            now = storage.stamp(self.clock)
            db.execute("INSERT INTO source_verifications(source,channel,detected_at,reminder_next_try) VALUES(?,?,?,?)",
                       ("fj-cg", key, now, now))
        result = self.get(key)
        self.assertEqual(result["raw_window_union"], [self.interval(0, 12)])
        self.assertEqual(result["run_state"], "blocked")
        self.assertFalse(result["evidence_supported"])
        self.assertIsNone(result["compatible_tasks"])
        self.assertIsNone(result["stages"])
