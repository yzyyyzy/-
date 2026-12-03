import asyncio
import json
import sqlite3
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

import monitor
import storage
from notice_fields import merge_attachment, parse_fields


class ReminderHoldTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)

        @contextmanager
        def connection(*args, **kwargs):
            with self.db:
                yield self.db

        self.connection = connection
        self.clock = datetime(2026, 12, 3, 9, tzinfo=storage.TZ)
        self.enterContext(patch.object(storage, "now", side_effect=lambda: self.clock))
        with patch.object(storage, "connection", connection):
            storage.initialize()
        self.original = dict(url="https://example.invalid/base", title="消防采购", buyer="采购人",
                             number="A01", package="", kind="招标", region="浙江",
                             published="2026-12-03T08:00:00+08:00", published_precision="time",
                             deadline="2026-12-05T09:00:00+08:00",
                             evidence={"deadline": dict(status="已提取", raw="12 月 5 日 9:00")})
        self.project_id = self.ingest(self.original)
        self.tick()

    def ingest(self, item):
        with self.db:
            return storage.ingest(self.db, item, "test", silent=True, destinations=("飞书",))

    def correction(self, name, deadline, proof, status="", hour=10):
        return dict(self.original, url=f"https://example.invalid/{name}", kind="更正",
                    related=[self.original["url"]], published=f"2026-12-03T{hour:02}:00:00+08:00",
                    deadline=deadline, status=status, evidence={"deadline": proof})

    def tick(self):
        with self.db:
            storage.reminders(self.db, ("飞书",), self.clock)

    def latest(self):
        return json.loads(self.db.execute("SELECT data FROM projects WHERE id=?", (self.project_id,)).fetchone()[0])

    def deliveries(self):
        return self.db.execute("""SELECT d.*,e.data FROM deliveries d JOIN events e ON e.id=d.event_id
                                  WHERE e.kind='截止预警' ORDER BY e.id""").fetchall()

    def conflict(self):
        self.ingest(self.correction("conflict", None, dict(status="日期不一致，待核", raw="两个日期")))

    def test_conflict_fences_legacy_sender_and_recovers_original(self):
        self.conflict()
        self.conflict()
        latest = self.latest()
        hold = latest["evidence"]["deadline_hold"]
        self.assertEqual(hold["deadline"], self.original["deadline"])
        self.assertEqual(hold["conflict"]["evidence"]["raw"], "两个日期")
        self.assertEqual(latest["evidence"]["deadline"]["raw"], "12 月 5 日 9:00")
        self.assertIsNone(latest["deadline"])  # Older code cannot create a new bucket from this project.
        held, = self.deliveries()
        self.assertIsNone(held["sent"])
        self.assertEqual(held["next_try"], self.original["deadline"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM deliveries WHERE sent IS NULL AND next_try<=?",
                                         (storage.stamp(self.clock),)).fetchone()[0], 0)
        # A new SQLite connection models restart without process-local state.
        restored = sqlite3.connect(":memory:")
        self.addCleanup(restored.close)
        restored.row_factory = sqlite3.Row
        self.db.backup(restored)
        self.db = restored
        self.tick()
        self.assertIsNone(self.deliveries()[0]["sent"])
        self.ingest(self.correction("confirmed", self.original["deadline"], dict(status="已提取"), hour=11))
        entry, = self.deliveries()
        self.assertNotIn("暂缓", entry["error"] or "")
        self.assertIsNone(entry["sent"])

    def test_failure_and_old_repost_do_not_remove_trusted_deadline(self):
        self.ingest(self.correction("incomplete", None, dict(status="待核")))
        self.ingest(dict(self.original, deadline=None, evidence={"deadline": {"status": "日期不一致，待核"}}))
        self.assertEqual(self.latest()["deadline"], self.original["deadline"])
        self.assertIsNone(self.deliveries()[0]["sent"])

    def test_confirmed_date_only_extension_cancels_old_and_preserves_evidence(self):
        self.conflict()
        self.ingest(self.correction("date", None, dict(status="仅日期", date="2026-12-06"), hour=11))
        self.tick()
        latest = self.latest()
        self.assertEqual(latest["evidence"]["last_trusted_deadline"]["deadline"], self.original["deadline"])
        self.assertEqual(storage.deadline_value(latest), "2026-12-06")
        self.assertIsNone(latest["deadline"])
        row, = self.deliveries()
        self.assertIn("已取消", row["error"])

    def test_new_exact_deadline_has_independent_event_and_sent_is_never_replayed(self):
        self.db.execute("UPDATE deliveries SET sent=?", (storage.stamp(self.clock),))
        self.conflict()
        new_deadline = "2026-12-05T14:00:00+08:00"
        self.ingest(self.correction("replacement", new_deadline, dict(status="已提取"), hour=11))
        self.tick()
        self.tick()
        original, new = self.deliveries()
        self.assertIsNotNone(original["sent"])
        self.assertIsNone(new["sent"])
        self.assertEqual(json.loads(new["data"])["deadline"], new_deadline)

    def test_pause_resume_crosses_bucket_then_termination_cancels(self):
        self.ingest(self.correction("pause", None, {}, status="暂停"))
        self.clock += timedelta(hours=25)
        self.tick()
        held, = self.deliveries()
        self.assertIsNone(held["sent"])
        self.ingest(self.correction("resume", None, {}, status="恢复", hour=11))
        self.tick()
        old, new = self.deliveries()
        self.assertIn("档位", old["error"])
        self.assertEqual(json.loads(new["data"])["hours"], 24)
        ended = self.correction("terminate", None, {}, status="终止", hour=12)
        self.ingest(dict(ended, kind="终止"))
        self.assertIn("已取消", self.deliveries()[1]["error"])

    def test_expiration_while_held_cancels_without_resume(self):
        self.conflict()
        self.clock += timedelta(days=3)
        self.tick()
        row, = self.deliveries()
        self.assertIn("已取消", row["error"])

    def test_linked_body_and_attachment_conflict_use_same_hold(self):
        corrected = self.correction("pdf", None, {})
        text = "递交截止时间：2026-12-06 09:00"
        corrected.update(parse_fields(text, corrected["url"], kind="更正"))
        merge_attachment(corrected, parse_fields("递交截止时间：2026-12-07",
                                                 "https://example.invalid/notice.pdf", origin="PDF 附件"))
        self.ingest(corrected)
        self.assertIn("conflict", self.latest()["evidence"]["deadline_hold"])
        self.tick()
        self.assertEqual(len(self.deliveries()), 1)

    def test_send_due_keeps_held_reminder_but_dispatches_normal_project_change(self):
        with self.db:
            storage.ingest(self.db, dict(self.original, budget=100), "test", silent=True)
            correction = self.correction("change", None, dict(status="日期不一致，待核"))
            storage.ingest(self.db, dict(correction, budget=200), "test", destinations=("飞书",))
        deliver = AsyncMock()
        with (patch.object(monitor, "connection", self.connection),
              patch.object(monitor, "targets", return_value={"飞书": "https://example.invalid"}),
              patch.object(monitor, "read_sources", return_value=[]),
              patch.object(monitor, "now", side_effect=lambda: self.clock),
              patch.object(monitor, "send_feishu", deliver)):
            asyncio.run(monitor.send_due({}))
        self.assertEqual(deliver.await_count, 1)
        self.assertIsNone(self.deliveries()[0]["sent"])
        self.assertIsNotNone(self.db.execute(
            "SELECT sent FROM deliveries JOIN events ON event_id=id WHERE kind='项目变更'").fetchone()[0])
