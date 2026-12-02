import asyncio
import copy
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock, patch

import dated_scan
import fujian_session
import monitor
import storage
from migrate_channel_ids import COLUMNS, initialize_runtime, migrate, preflight
from source_validator import CollectionPaused, ConfigurationError, collection_guard, iter_channels, read_sources, validate


class SourceConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.config = copy.deepcopy(read_sources())

    def test_stable_ids_survive_source_edits(self):
        source = self.config[0]
        before = {c["id"] for c in source["channels"]}
        source["channels"].reverse()
        removed = source["channels"].pop(1)["id"]
        new = dict(source["channels"][0], id="insertion")
        source["channels"].insert(1, new)
        source["channels"][0].update(name="新栏目名", url="https://zfcg.czt.zj.gov.cn/new")
        self.assertEqual({key for key, _, _ in iter_channels([source])}, (before - {removed}) | {"insertion"})
        self.assertEqual(validate(self.config)[0], [])

    def test_report_multiple_invalid_fields(self):
        source = self.config[0]
        self.config.append(copy.deepcopy(source))
        a, b, c = source["channels"]
        a.update(url="ftp://example.org", adapter="bad-adapter")
        b.update(id=a["id"], url="https://outside.test/")
        c.pop("id")
        c.pop("selector")
        c.pop("next")
        errors, _ = validate(self.config)
        for expected in ("重复 ID zj-cg", "重复 ID zj-cg-notice", "缺少 ID", "bad-adapter",
                         "outside.test", "HTTP(S)", ".selector:", ".next:"):
            self.assertTrue(any(expected in error for error in errors), expected)

    def test_url_credentials_invalid_port_and_selector(self):
        for url in ("https://user@www.ccgp.gov.cn", "https://www.ccgp.gov.cn:99999",
                    "https://invalid..test/", "/relative", "http://"):
            with self.subTest(url=url):
                self.config[6]["channels"][0]["url"] = url
                self.assertTrue(validate(self.config)[0])
        self.config[0]["channels"][2]["next"] = "div["
        self.assertTrue(any(".next:" in error for error in validate(self.config)[0]))

    def test_valid_live_configuration_all_modes(self):
        errors, warnings = validate(self.config)
        self.assertEqual((errors, warnings), ([], []))
        self.assertEqual((len(self.config), len(list(iter_channels(self.config)))), (15, 37))
        self.assertTrue(dated_scan.enabled("zj-cg-notice", self.config[0]["channels"][0]))

    def test_effective_enabled_and_resume(self):
        source = self.config[0]
        a, b, _ = source["channels"]
        a["enabled"] = False
        with patch("monitor.read_sources", return_value=self.config), patch(
                "source_validator.read_sources", return_value=self.config):
            self.assertNotIn(a["id"], monitor.enabled_channels())
            self.assertIn(b["id"], monitor.enabled_channels())
            with self.assertRaises(CollectionPaused):
                collection_guard(a["id"])()
            source["enabled"] = False
            self.assertNotIn(b["id"], monitor.enabled_channels())
            source["enabled"] = True
            del a["enabled"]
            collection_guard(a["id"])()
            self.assertIn(a["id"], monitor.enabled_channels())

    def test_guard_rejects_invalid_runtime_config(self):
        with patch("source_validator.SOURCE_FILE", Path("missing-config.json")):
            with self.assertRaises(CollectionPaused):
                collection_guard("zj-cg-notice")()

    def test_invalid_startup_configuration_precedes_database_initialization(self):
        with patch("migrate_channel_ids.read_sources", side_effect=ConfigurationError("bad config")), patch(
                "storage.initialize") as initialize:
            with self.assertRaises(ConfigurationError):
                initialize_runtime()
            initialize.assert_not_called()


class SourceMigrationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "old.sqlite3"
        self.backup = Path(directory.name) / "backup.sqlite3"
        self.mapping = {"zj-cg:0": "zj-cg-notice"}
        storage.initialize(self.path, audit=False)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
              INSERT INTO channels VALUES('zj-cg:0','{"next_at":"later"}');
              INSERT INTO backfill_jobs VALUES(7,'zj-cg:0','a','b',1,'{"page":4}','next','failed');
              INSERT INTO detail_jobs VALUES('zj-cg:0','url','{}',2,'first','next',3,'failed');
              INSERT INTO dated_list_scans(channel,day,fingerprint,generation,observed_at,confirmed_page,total,last_read)
                VALUES('zj-cg:0','a','hash',3,'first',4,50,'last');
              INSERT INTO dated_list_pages VALUES('zj-cg:0','a','hash',4,'[]');
              INSERT INTO dated_job_days VALUES(7,'a','hash',3,4,NULL);
              INSERT INTO dated_list_coverage VALUES('zj-cg:0','a','hash',3,'a','b',4,'last','last_page');
              INSERT INTO source_verifications(id,source,channel,detected_at,reminder_next_try)
                VALUES(4,'fj-cg','zj-cg:0','first','next');
              INSERT INTO source_verification_confirmations VALUES(4,'next',2,NULL,'failed');
              INSERT INTO projects VALUES(9,'project','{}',1,'first','last');
              INSERT INTO notices VALUES('url',9,'zj-cg','fingerprint','{}','first');
              INSERT INTO versions VALUES(1,9,'url','{}','first');
              INSERT INTO events VALUES(2,9,'new','{}','first',NULL);
              INSERT INTO deliveries VALUES(2,'飞书',1,'next',NULL,'failed');
            """)

    def run_migration(self):
        return migrate(self.path, self.mapping, set(self.mapping.values()), self.backup)

    def test_all_channel_values_and_payloads_survive(self):
        self.assertEqual(set(self.run_migration()), set(COLUMNS))
        with closing(sqlite3.connect(self.path)) as db, closing(sqlite3.connect(self.backup)) as previous:
            for table, field in COLUMNS.items():
                self.assertEqual(db.execute(f"SELECT {field} FROM {table}").fetchone()[0], "zj-cg-notice")
                self.assertEqual(previous.execute(f"SELECT {field} FROM {table}").fetchone()[0], "zj-cg:0")
            for table in ("projects", "notices", "versions", "events", "deliveries", "dated_job_days",
                          "source_verification_confirmations"):
                self.assertEqual(db.execute(f"SELECT * FROM {table}").fetchall(),
                                 previous.execute(f"SELECT * FROM {table}").fetchall())
            self.assertEqual(db.execute("SELECT cursor,next_try,error FROM backfill_jobs").fetchone(),
                             ('{"page":4}', "next", "failed"))
            preflight(db)
        self.assertIsNone(self.run_migration())

    def test_unknown_legacy_key_stops_migration(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO channels VALUES('missing:1','{}')")
        with self.assertRaisesRegex(ValueError, "missing:1"):
            self.run_migration()
        self.assertFalse(self.backup.exists())

    def test_conflicting_target_stops_migration(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO channels VALUES('zj-cg-notice','{}')")
        with self.assertRaisesRegex(ValueError, "同时存在"):
            self.run_migration()
        self.assertFalse(self.backup.exists())

    def test_sql_failure_rolls_back_and_keeps_backup(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TRIGGER fail BEFORE UPDATE ON detail_jobs
                BEGIN SELECT RAISE(ABORT, 'simulated migration failure'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "simulated migration failure"):
            self.run_migration()
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT id FROM channels").fetchone(), ("zj-cg:0",))
            self.assertFalse(db.execute("SELECT 1 FROM sqlite_schema WHERE name='schema_migrations'").fetchone())
        self.assertTrue(self.backup.is_file())


class PausedTaskTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        db = patch.object(storage, "DB", Path(directory.name) / "test.sqlite3")
        db.start()
        self.addCleanup(db.stop)
        storage.initialize()
        self.paused = True

    def guard(self):
        if self.paused:
            raise CollectionPaused()

    async def test_paused_backfill_keeps_row_and_resumes(self):
        fetcher = type("Fetcher", (), {"collection_guard": staticmethod(self.guard)})()
        with storage.connection() as db:
            db.execute("INSERT INTO backfill_jobs VALUES(1,'test','2026-01-01','2026-01-02',1,'{}','next','error')")
            job = db.execute("SELECT * FROM backfill_jobs").fetchone()
        async def page(*args, cursor, **kwargs):
            cursor["recognized"] = True
            return [], False
        with patch("monitor.scan_list", side_effect=page) as scan:
            await monitor.backfill_step(fetcher, job, {})
            scan.assert_not_awaited()
            with storage.connection() as db:
                self.assertEqual(tuple(db.execute("SELECT * FROM backfill_jobs").fetchone()), tuple(job))
            self.paused = False
            await monitor.backfill_step(fetcher, job, {})
            scan.assert_awaited_once()
            with storage.connection() as db:
                self.assertIsNone(db.execute("SELECT * FROM backfill_jobs").fetchone())

    async def test_paused_details_and_attachments_remain_queued(self):
        fetcher = type("Fetcher", (), {"collection_guard": staticmethod(self.guard)})()
        with storage.connection() as db:
            db.executemany("INSERT INTO detail_jobs VALUES('test',?,?,?,'first','next',2,'failed')",
                           [(str(i), json.dumps({"attachment_check": i == 3}), min(i, 2)) for i in range(4)])
            jobs = db.execute("SELECT * FROM detail_jobs ORDER BY url").fetchall()
        with patch("monitor.detail_body", new_callable=AsyncMock) as detail, patch(
                "monitor.process_attachments", new_callable=AsyncMock) as attachment:
            for job in jobs:
                await monitor.process_detail(fetcher, job, {}, {}, {})
            detail.assert_not_awaited()
            attachment.assert_not_awaited()
        with storage.connection() as db:
            self.assertEqual(db.execute("SELECT * FROM detail_jobs ORDER BY url").fetchall(), jobs)

    async def test_pause_between_shared_requests_preserves_scan(self):
        channel = copy.deepcopy(read_sources()[0]["channels"][0])
        key = channel["id"]
        day = storage.now().date()
        fingerprint = dated_scan.fingerprint(channel)
        with storage.connection() as db:
            db.execute("""INSERT INTO dated_list_scans(channel,day,fingerprint,generation,observed_at,
                confirmed_page,total,last_read) VALUES(?,?,?,1,?,1,2,?)""",
                       (key, day.isoformat(), fingerprint, storage.stamp(), storage.stamp()))
            db.execute("INSERT INTO dated_list_pages VALUES(?,?,?,1,'[]')", (key, day.isoformat(), fingerprint))
            before = db.execute("SELECT * FROM dated_list_scans").fetchone()
        self.paused = False
        async def page(*args, **kwargs):
            self.paused = True
            return [], False, 2
        fetcher = type("Fetcher", (), {"collection_guard": staticmethod(self.guard)})()
        with patch("dated_scan.dated_procurement_page", side_effect=page) as request:
            with self.assertRaises(CollectionPaused):
                await dated_scan.advance(fetcher, key, channel, day, enqueue=None, on_close=None, write_state=None)
            request.assert_awaited_once()
        with storage.connection() as db:
            self.assertEqual(db.execute("SELECT * FROM dated_list_scans").fetchone(), before)

    async def test_fujian_paused_incident_does_not_block_sibling(self):
        enabled = {"fj-cg-notice": {}, "fj-cg-correction": {}}
        session = fujian_session.FujianSession({}, channel_provider=lambda: enabled)
        with storage.connection() as db:
            session.challenged(db, "fj-cg-notice")
            first = session.active(db)
            del enabled["fj-cg-notice"]
            self.assertIsNone(session.active(db))
            session.challenged(db, "fj-cg-correction")
            self.assertEqual(session.active(db)["channel"], "fj-cg-correction")
            self.assertEqual(db.execute("SELECT * FROM source_verifications WHERE id=?", (first["id"],)).fetchone(), first)
        with self.assertRaises(fujian_session.VerificationChanged):
            await session.open_verification(first["id"])
