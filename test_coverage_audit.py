import asyncio
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import coverage_audit as audit
import dated_scan
import monitor
import storage
from migrate_channel_ids import backup_database, snapshot
from migrate_coverage_audit import migrate
from test_list_coverage import DATED
from test_monitor import notice


class CoverageAuditTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(folder) / "state.sqlite3"
        self.enterContext(patch.object(storage, "DB", self.path))
        self.at = datetime(2026, 12, 2, 12, tzinfo=storage.TZ)
        self.enterContext(patch("storage.now", side_effect=lambda: self.at))
        self.enterContext(patch("dated_scan.now", side_effect=lambda: self.at))
        self.source, self.channel = next((s, c) for key, s, c in monitor.source_list() if key == DATED)
        self.day = (self.at - timedelta(days=1)).date()
        self.query = (DATED, self.day.isoformat(), dated_scan.fingerprint(self.channel))

    def listing(self, number):
        return notice(str(number), published=storage.stamp(dated_scan.day_start(self.day) + timedelta(hours=9)))

    def detail(self, day=None):
        with storage.connection(read_only=True) as db:
            return dated_scan.coverage_detail(db, DATED, self.channel, day or self.day, self.at, source=self.source["id"])

    def test_middle_page_replacement_recreates_closed_window_and_recovers(self):
        storage.initialize()
        start, end = dated_scan.day_start(self.day), dated_scan.day_end(self.day)
        with storage.connection() as db:
            monitor.add_backfill(db, DATED, dated_scan.format_bound(start), dated_scan.format_bound(end), True)
            previous = self.day - timedelta(days=1)
            for day, fingerprint in ((previous, self.query[2]), (self.day, "another-query")):
                db.execute("INSERT INTO dated_list_coverage VALUES(?,?,?,1,?,?,1,?,'last_page')", (
                    DATED, day.isoformat(), fingerprint, dated_scan.format_bound(dated_scan.day_start(day)),
                    dated_scan.format_bound(dated_scan.day_end(day)), storage.stamp()))
        pages = [[self.listing(i)] for i in range(4)]
        calls = []

        async def page(_fetcher, _channel, offset, *_args, **_kwargs):
            calls.append(offset + 1)
            return pages[offset], offset == 3, 4

        async def check(*, refresh=False):
            return await monitor.advance_dated(object(), DATED, self.channel, self.day, refresh=refresh)

        async def run():
            for _ in pages:
                await check()
            self.assertEqual(self.detail()["confirmed"], [])
            await check()
            with storage.connection() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 0)
            self.assertEqual(self.detail()["reconciliation"]["expected"], 4)
            self.at += timedelta(seconds=1)
            calls.clear()
            pages[2] = [self.listing("replacement")]
            await check(refresh=True)
            self.assertEqual(calls, [1, 4, 2])
            self.assertEqual(len(self.detail()["confirmed"]), 1)
            dated_scan.LOCKS.clear()
            calls.clear()
            self.at += timedelta(seconds=1)
            await check(refresh=True)
            self.assertEqual(calls, [1, 4, 3])
            disputed = self.detail()
            self.assertEqual(disputed["review_pending"], [disputed["target"]])
            self.assertEqual(disputed["confirmed"], [])
            self.assertEqual(disputed["continuous_through"], disputed["target"]["start"])
            self.assertEqual(disputed["invalidations"][0]["evidence"][0]["reason"], "last_page")
            self.assertEqual(disputed["attempts"][0]["result"], "changed")
            self.assertEqual(disputed["attempts"][0]["checks"][-1]["page"], 3)
            self.assertEqual(len(self.detail(previous)["confirmed"]), 1)
            with storage.connection() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM dated_coverage_invalidations").fetchone()[0], 1)
                self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 1)
                self.assertEqual(db.execute("SELECT count(*) FROM dated_list_coverage").fetchone()[0], 3)
            self.at += timedelta(minutes=2)
            for index in range(5):
                with storage.connection() as db:
                    job = db.execute("SELECT * FROM backfill_jobs").fetchone()
                if index == 1:
                    dated_scan.LOCKS.clear()
                await monitor.backfill_dated(object(), job, self.channel)
            recovered = self.detail()
            self.assertEqual(recovered["review_pending"], [])
            self.assertEqual(len(recovered["confirmed"]), 1)
            self.assertEqual(recovered["invalidations"][0]["replacement_generation"], 2)
            self.assertEqual(recovered["reconciliation"]["expected"], 4)
            with storage.connection() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 0)
                self.assertEqual(db.execute("SELECT count(*),sum(json_extract(data,'$.silent')) FROM detail_jobs").fetchone()[:],
                                 (5, 5))

        with patch("dated_scan.dated_procurement_page", side_effect=page):
            asyncio.run(run())

    def test_head_growth_restarts_incomplete_round_without_losing_candidates(self):
        storage.initialize()
        start, end = dated_scan.day_start(self.day), dated_scan.day_end(self.day)
        with storage.connection() as db:
            monitor.add_backfill(db, DATED, dated_scan.format_bound(start), dated_scan.format_bound(end), True)
        rows = [self.listing(i) for i in range(3)]

        async def page(_fetcher, _channel, index, lower, upper, **_kwargs):
            self.assertEqual((lower, upper), (start, end))
            return [rows[index]], index == len(rows) - 1, len(rows)

        async def advance(refresh=False):
            await monitor.advance_dated(object(), DATED, self.channel, self.day, refresh=refresh)

        async def run():
            await advance()
            for number in range(3, 6):
                rows.insert(0, self.listing(number))
                self.at += timedelta(seconds=1)
                await advance(refresh=True)
                self.assertEqual(self.detail()["confirmed"], [])
                with storage.connection() as db:
                    checkpoint = db.execute("SELECT generation,confirmed_page FROM dated_list_scans").fetchone()
                    self.assertEqual(tuple(checkpoint), (number - 1, 1))
            with storage.connection() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs").fetchone()[0], 4)
                self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 1)
            dated_scan.LOCKS.clear()
            for _ in range(len(rows) - 1 + max(0, len(rows) - 3)):
                await advance()
            self.assertEqual(len(self.detail()["confirmed"]), 1)
            self.assertEqual(self.detail()["reconciliation"]["expected"], len(rows))
            with storage.connection() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 0)
                self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs").fetchone()[0], len(rows))

        with patch("dated_scan.dated_procurement_page", side_effect=page):
            asyncio.run(run())

    def test_body_and_attachment_reconciliation_are_independent(self):
        storage.initialize()
        rows = [self.listing(i) for i in range(100)]
        start, end = dated_scan.day_start(self.day), dated_scan.day_end(self.day)
        with storage.connection() as db:
            monitor.add_backfill(db, DATED, dated_scan.format_bound(start), dated_scan.format_bound(end), True)

        async def page(_fetcher, _channel, offset, *_args, **_kwargs):
            return rows[offset * 15:(offset + 1) * 15], offset == 6, 100

        async def body(_fetcher, row, _source, _channel):
            return {**row, "budget": None, "evidence": {}, "attachments": ["https://example.org/unsupported.pdf"]
                    if row["url"] in {item["url"] for item in rows[:3]} else []}

        class Fetcher:
            async def pdf(self, _url):
                return ""

        config = dict.fromkeys(("FEISHU_WEBHOOK", "FEISHU_SECRET", "EVENT_WEBHOOK", "EVENT_SECRET"), "")

        async def run():
            fetcher = Fetcher()
            for _ in range(11):
                await monitor.advance_dated(fetcher, DATED, self.channel, self.day)
            for index, row in enumerate(rows):
                with storage.connection() as db:
                    job = db.execute("SELECT * FROM detail_jobs WHERE channel=? AND url=?", (DATED, row["url"])).fetchone()
                    if 80 <= index < 85:
                        db.execute("UPDATE detail_jobs SET attempts=1,error='mock timeout' WHERE channel=? AND url=?",
                                   (DATED, row["url"]))
                if index < 80:
                    await monitor.process_detail(fetcher, job, self.source, self.channel, config)
            with storage.connection() as db:
                job = db.execute("SELECT * FROM detail_jobs WHERE channel=? AND url=?", (DATED, rows[0]["url"])).fetchone()
            await monitor.process_detail(fetcher, job, self.source, self.channel, config)
            with storage.connection() as db:
                remaining = db.execute("SELECT error FROM detail_jobs WHERE channel=? AND url=?",
                                       (DATED, rows[0]["url"])).fetchone()
                self.assertIsNone(remaining, remaining["error"] if remaining else None)

        with (patch("dated_scan.dated_procurement_page", side_effect=page),
              patch("monitor.detail_body", side_effect=body)):
            asyncio.run(run())
        data = self.detail()["reconciliation"]
        self.assertEqual(data["expected"], 100)
        self.assertEqual(data["reported"][0]["reported_total"], 100)
        self.assertEqual(data["body"], dict(ingested=80, pending=15, retrying=5, failed=0, unknown=0))
        self.assertEqual(data["attachments"], dict(not_needed=77, pending=2, retrying=0, success=0,
                                                   partial=0, failed=1, unknown=0))

    def test_migration_backup_repeat_and_transaction_rollback(self):
        storage.initialize(audit=False)
        with storage.connection() as db:
            db.execute("INSERT INTO backfill_jobs VALUES(7,?,?,?,1,?,?,?)",
                       (DATED, storage.stamp(self.at), storage.stamp(self.at), '{"page":4}', storage.stamp(), 'retry'))
            db.execute("INSERT INTO dated_job_days VALUES(7,?,?,3,4,NULL)", self.query[1:])
            db.execute("INSERT INTO detail_jobs VALUES(?,?,?,2,?,?,1,'retry')",
                       (DATED, "url", json.dumps(self.listing(0)), storage.stamp(), storage.stamp()))
        first_backup = self.path.with_name("failed-backup.sqlite3")
        backup = self.path.with_name("backup.sqlite3")
        restored = self.path.with_name("restored.sqlite3")
        create = audit.create_schema

        def fail_after_create(db):
            create(db)
            raise sqlite3.OperationalError("injected failure")

        with patch("coverage_audit.create_schema", side_effect=fail_after_create):
            with self.assertRaisesRegex(sqlite3.OperationalError, "injected"):
                migrate(self.path, first_backup)
        with closing(sqlite3.connect(self.path)) as db, closing(sqlite3.connect(first_backup)) as copied:
            self.assertEqual(snapshot(db, {}), snapshot(copied, {}))
        self.assertEqual(migrate(self.path, backup)["backfill_jobs"], 1)
        self.assertIsNone(migrate(self.path, backup))
        backup_database(backup, restored)
        with closing(sqlite3.connect(self.path)) as db, closing(sqlite3.connect(restored)) as copied:
            self.assertTrue(audit.has_version(db))
            self.assertFalse(audit.has_version(copied))
            before, _ = snapshot(copied, {})
            after, _ = snapshot(db, {})
            self.assertEqual({table: after[table] for table in before}, before)
