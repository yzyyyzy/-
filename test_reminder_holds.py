import asyncio
import json
import sqlite3
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta
from unittest.mock import patch

import httpx

import monitor
import storage
import webapp
from notice_fields import merge_attachment, parse_fields


class DeadlinePushTests(unittest.TestCase):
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

    def ingest(self, item, *, silent=True, destinations=("飞书",)):
        with self.db:
            return storage.ingest(self.db, item, "test", silent=silent, destinations=destinations)

    def correction(self, name, deadline, proof, status="", hour=10):
        return dict(self.original, url=f"https://example.invalid/{name}", kind="更正",
                    related=[self.original["url"]], published=f"2026-12-03T{hour:02}:00:00+08:00",
                    deadline=deadline, status=status, evidence={"deadline": proof})

    def latest(self):
        return json.loads(self.db.execute("SELECT data FROM projects WHERE id=?", (self.project_id,)).fetchone()[0])

    def seed_legacy(self, count=1):
        due = storage.stamp(self.clock)
        with self.db:
            for index in range(count):
                event = self.db.execute(
                    "INSERT INTO events(project_id,kind,data,time,event_key) VALUES(?,?,?,?,?)",
                    (self.project_id, "截止预警", storage.encode(dict(self.original, hours=72)), due, f"old:{index}"))
                attempts, error = ((0, None), (2, "HTTP 503"), (1, "截止预警暂缓 fixture"))[index % 3]
                for channel in ("飞书", "事件"):
                    self.db.execute(
                        "INSERT INTO deliveries(event_id,channel,next_try,attempts,error) VALUES(?,?,?,?,?)",
                        (event.lastrowid, channel, due, attempts, error))

    def legacy_rows(self):
        return [tuple(row) for row in self.db.execute("""
            SELECT e.*,d.channel,d.attempts,d.next_try,d.sent,d.error
            FROM events e LEFT JOIN deliveries d ON e.id=d.event_id
            WHERE e.kind='截止预警' ORDER BY e.id,d.channel""")]

    def dispatch(self, handler):
        destinations = {"飞书": "https://example.invalid/feishu", "事件": "https://example.invalid/event"}
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        with (patch.object(monitor, "connection", self.connection),
              patch.object(monitor, "targets", return_value=destinations),
              patch.object(monitor, "read_sources", return_value=[]),
              patch.object(monitor, "now", side_effect=lambda: self.clock),
              patch.object(monitor.httpx, "AsyncClient", return_value=client)):
            asyncio.run(monitor.send_due({"EVENT_SECRET": "fixture", "FEISHU_SECRET": "fixture"}))

    def test_clock_windows_and_direct_emit_produce_no_reminder(self):
        self.assertTrue(self.db.execute("SELECT subscribed FROM projects").fetchone()[0])

        def unexpected(request):
            self.fail(f"Unexpected network request: {request.url}")

        for offset, window in ((0, 72), (24, 24), (25, 24), (49, 24)):
            with self.subTest(offset=offset):
                self.clock = datetime(2026, 12, 3, 9, tzinfo=storage.TZ) + timedelta(hours=offset)
                with self.db:
                    storage.emit(self.db, self.project_id, "截止预警", {"hours": window}, ("飞书", "事件"))
                self.dispatch(unexpected)
                self.dispatch(unexpected)
                self.assertEqual(self.legacy_rows(), [])

    def test_large_legacy_queue_does_not_block_normal_delivery_on_either_channel(self):
        self.seed_legacy(36)
        before = self.legacy_rows()
        self.ingest(dict(self.original, budget=100))
        correction = self.correction("change", "2026-12-05T14:00:00+08:00", dict(status="已提取"))
        self.ingest(dict(correction, budget=200), silent=False, destinations=("飞书", "事件"))
        payloads = {}

        def receive(request):
            self.assertNotIn(request.url.path, payloads)
            payloads[request.url.path] = (request.headers, json.loads(request.content))
            return httpx.Response(200, json={"code": 0})

        self.dispatch(receive)
        self.dispatch(receive)
        self.assertEqual(self.legacy_rows(), before)
        self.assertEqual(set(payloads), {"/feishu", "/event"})
        post = payloads["/feishu"][1]["content"]["post"]["zh_cn"]
        self.assertTrue(any("递交截止" in node["text"] for paragraph in post["content"] for node in paragraph))
        self.assertEqual(post["content"][-1], [dict(tag="a", text="查看原文", href=correction["url"])])
        headers, event = payloads["/event"]
        self.assertEqual(event["kind"], "项目变更")
        self.assertEqual(headers["X-Event-Id"], str(event["id"]))
        self.assertEqual(event["notice"]["source_url"], correction["url"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM deliveries WHERE event_id=? AND sent IS NOT NULL AND attempts=1",
                                         (event["id"],)).fetchone()[0], 2)
        with patch.object(webapp, "connection", self.connection):
            self.assertEqual(sum(item["kind"] == "截止预警" for item in webapp.events(0, 100)["items"]), 36)

    def test_conflict_and_confirmed_date_keep_evidence_and_legacy_delivery(self):
        self.seed_legacy()
        before = self.legacy_rows()
        self.ingest(self.correction("conflict", None, dict(status="日期不一致，待核", raw="两个日期")))
        latest = self.latest()
        hold = latest["evidence"]["deadline_hold"]
        self.assertEqual(hold["deadline"], self.original["deadline"])
        self.assertEqual(hold["conflict"]["evidence"]["raw"], "两个日期")
        self.assertEqual(latest["evidence"]["deadline"]["raw"], "12 月 5 日 9:00")
        self.assertIsNone(latest["deadline"])
        self.ingest(self.correction("date", None, dict(status="仅日期", date="2026-12-06"), hour=11))
        latest = self.latest()
        self.assertEqual(latest["evidence"]["last_trusted_deadline"]["deadline"], self.original["deadline"])
        self.assertEqual(storage.deadline_value(latest), "2026-12-06")
        self.assertIsNone(latest["deadline"])
        self.assertEqual(self.legacy_rows(), before)

    def test_failure_and_old_repost_do_not_remove_trusted_deadline(self):
        self.ingest(self.correction("incomplete", None, dict(status="待核")))
        self.ingest(dict(self.original, deadline=None, evidence={"deadline": {"status": "日期不一致，待核"}}))
        self.assertEqual(self.latest()["deadline"], self.original["deadline"])
        self.assertEqual(self.legacy_rows(), [])

    def test_pause_resume_and_termination_preserve_legacy_delivery(self):
        self.seed_legacy()
        before = self.legacy_rows()
        self.ingest(self.correction("pause", None, {}, status="暂停"))
        self.assertEqual(self.latest()["status"], "暂停")
        self.clock += timedelta(hours=25)
        self.ingest(self.correction("resume", None, {}, status="恢复", hour=11))
        self.assertEqual(self.latest()["deadline"], self.original["deadline"])
        ended = self.correction("terminate", None, {}, status="终止", hour=12)
        self.ingest(dict(ended, kind="终止"))
        self.assertEqual(self.latest()["status"], "终止")
        self.assertEqual(self.legacy_rows(), before)

    def test_linked_body_and_attachment_conflict_keep_same_evidence(self):
        corrected = self.correction("pdf", None, {})
        corrected.update(parse_fields("递交截止时间：2026-12-06 09:00", corrected["url"], kind="更正"))
        merge_attachment(corrected, parse_fields("递交截止时间：2026-12-07",
                                                 "https://example.invalid/notice.pdf", origin="PDF 附件"))
        self.ingest(corrected)
        self.assertIn("conflict", self.latest()["evidence"]["deadline_hold"])
        self.assertEqual(self.legacy_rows(), [])

    def test_fujian_link_review_only_cancels_other_delivery_types(self):
        self.seed_legacy()
        before = self.legacy_rows()
        with self.db:
            self.db.execute("UPDATE notices SET source='fj-gg' WHERE url=?", (self.original["url"],))
            storage.emit(self.db, self.project_id, "新标讯", dict(self.original), ("飞书",))
            storage.review_fujian_link(self.db, self.original["url"])
        self.assertEqual(self.legacy_rows(), before)
        row = self.db.execute("SELECT sent,error FROM deliveries JOIN events ON event_id=id WHERE kind='新标讯'").fetchone()
        self.assertIsNotNone(row["sent"])
        self.assertIn("待核", row["error"])
