import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

import daily_digest
import monitor
import storage
from feishu_messages import MAX_PAYLOAD_BYTES, fit_feishu_post, fits_post


class DailyDigestTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db = directory / "test.sqlite3"
        self.backup = directory / "backup.sqlite3"
        self.enterContext(patch.object(storage, "DB", self.db))
        storage.initialize()
        self.enabled = daily_digest.migrate(self.db, self.backup)
        self.now = datetime(2026, 12, 9, 7, tzinfo=storage.TZ)

    def clock(self):
        return self.now

    def notice(self, project, url, published, title="消防采购"):
        item = dict(url=url, title=title, kind="招标", region="福建", published=published)
        with storage.connection() as db:
            db.execute("INSERT OR IGNORE INTO projects VALUES(?,?,?,?,?,?)",
                       (project, str(project), "{}", 0, storage.stamp(self.now), storage.stamp(self.now)))
            db.execute("INSERT INTO notices VALUES(?,?,?,?,?,?)",
                       (url, project, "test", "", storage.encode(item), storage.stamp(self.now)))

    def rows(self):
        with storage.connection() as db:
            return [dict(row) for row in db.execute("SELECT * FROM daily_digest_deliveries ORDER BY report_date,part")]

    async def test_cutoff_subscription_grouping_snapshot_and_zero_day(self):
        self.assertTrue(self.enabled)
        self.notice(1, "https://example.invalid/old", "2026-12-08", "消防旧公告")
        self.notice(1, "https://example.invalid/new?q=a&isIndex=", "2026-12-08T15:58:00Z", "消防新公告")
        self.notice(2, "https://example.invalid/wrong-day", "2026-12-08T16:01:00+00:00")
        self.notice(3, "https://example.invalid/no-match", "2026-12-08", "家具采购")
        self.notice(4, "https://example.invalid/eligible", "2026-12-07T16:01:00Z", "应急装备")
        self.notice(5, "https://example.invalid/unverified", "2026-12-08")
        with storage.connection() as db:
            db.execute("INSERT INTO fujian_link_reviews VALUES(?,?,?,?,?)",
                       ("https://example.invalid/unverified", 5, None, None, "待核"))
        send = AsyncMock()
        self.now -= timedelta(minutes=1)
        await daily_digest.deliver(send, clock=self.clock)
        self.assertEqual(self.rows(), [])
        self.now += timedelta(minutes=1)
        await daily_digest.deliver(send, clock=self.clock)
        payload = json.loads(self.rows()[0]["payload"])["post"]["zh_cn"]
        self.assertIn("共 2 个项目", payload["content"][0][0]["text"])
        self.assertEqual([line[1]["href"] for line in payload["content"][1::2]],
                         ["https://example.invalid/new?q=a&isIndex=", "https://example.invalid/eligible"])
        self.assertEqual(self.rows()[0]["state"], "sent")
        saved = self.rows()
        self.notice(6, "https://example.invalid/late", "2026-12-08")
        self.now += timedelta(hours=10)
        await daily_digest.deliver(send, clock=self.clock)
        self.assertEqual(self.rows(), saved)
        self.now += timedelta(days=4)
        await daily_digest.deliver(send, clock=self.clock)
        self.assertEqual(send.await_count, 2)
        new = self.rows()[-1]
        self.assertEqual(new["report_date"], "2026-12-12")
        self.assertIn("昨日无符合订阅条件", new["payload"])

    async def test_late_start_pagination_retry_unknown_and_midnight(self):
        self.now += timedelta(hours=11)
        for i in range(7):
            self.notice(i + 1, f"https://example.invalid/{i}?cExt=" + "p" * 6200, "2026-12-08")
        pages = []

        async def transport(message):
            pages.append(message)
            if len(pages) == 2:
                raise daily_digest.FeishuRejected("明确拒绝")
            if len(pages) == 4:
                raise httpx.ReadTimeout("simulated")

        await daily_digest.deliver(transport, clock=self.clock)
        self.assertEqual([r["state"] for r in self.rows()], ["sent", "retry", "pending", "pending"])
        await daily_digest.deliver(transport, clock=self.clock)
        self.assertEqual(len(pages), 2)
        self.now += timedelta(seconds=31)
        await daily_digest.deliver(transport, clock=self.clock)
        self.assertEqual([r["state"] for r in self.rows()], ["sent", "sent", "unknown", "pending"])
        self.assertEqual([r["attempts"] for r in self.rows()], [1, 2, 1, 0])
        expected_pages = [json.loads(row["payload"]) for row in self.rows()]
        self.assertEqual(pages, [expected_pages[i] for i in (0, 1, 1, 2)])
        self.assertTrue(all(fits_post(page) for page in pages))
        entries = [entry for page in expected_pages for entry in page["post"]["zh_cn"]["content"][1::2]]
        self.assertEqual([entry[0]["text"] for entry in entries], [f"{i}. " for i in range(1, 8)])
        self.assertTrue(all(entry[1]["tag"] == "a" and entry[1]["text"] == "消防采购" for entry in entries))
        for page in pages:
            lines = page["post"]["zh_cn"]["content"][1:]
            self.assertEqual(len(lines) % 2, 0)
            self.assertEqual(lines[1::2], [[{"tag": "text", "text": "福建 · 招标"}]] * (len(lines) // 2))
        self.assertNotIn("查看原文", json.dumps(pages, ensure_ascii=False))
        self.now += timedelta(seconds=31)
        await daily_digest.deliver(transport, clock=self.clock)
        self.assertEqual(len(pages), 4)
        self.now = (self.now + timedelta(days=1)).replace(hour=0, minute=0, second=0)
        await daily_digest.deliver(transport, clock=self.clock)
        self.assertEqual(len(pages), 4)

    async def test_interrupted_attempt_recovered_as_unknown(self):
        for i in range(2):
            self.notice(i + 1, f"https://example.invalid/{i}?cExt=" + "p" * 9000, "2026-12-08")
        daily_digest.prepare(self.now.date() - timedelta(days=1))
        date_key = (self.now.date() - timedelta(days=1)).isoformat()
        self.assertIsNotNone(daily_digest.claim(date_key, self.now))
        self.assertIsNone(daily_digest.claim(date_key, self.now))
        with storage.connection() as db:
            self.assertTrue(daily_digest.recover(db))
        send = AsyncMock()
        await daily_digest.deliver(send, clock=self.clock)
        send.assert_not_awaited()
        self.assertEqual([r["state"] for r in self.rows()], ["unknown", "pending"])

    async def test_actual_signed_feishu_request(self):
        url = "https://ljsca.shggzy.com/gqcgzbgg/9196222?cExt=official&isIndex="
        self.notice(1, url, "2026-12-08")
        config = dict(FEISHU_WEBHOOK="https://open.feishu.cn/open-apis/bot/v2/hook/fixture",
                      FEISHU_SECRET="fake", EVENT_WEBHOOK="", EVENT_SECRET="")
        received = []

        def handler(request):
            received.append(request.content)
            return httpx.Response(200, json={"code": 0})

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        with patch.object(monitor, "now", self.clock), patch.object(monitor.httpx, "AsyncClient", return_value=client):
            await monitor.send_daily_digest(config)
        payload, = map(json.loads, received)
        self.assertTrue(payload["sign"])
        self.assertEqual(payload["msg_type"], "post")
        self.assertLessEqual(len(received[0]), MAX_PAYLOAD_BYTES)
        link = payload["content"]["post"]["zh_cn"]["content"][1][1]
        self.assertEqual(link, {"tag": "a", "text": "消防采购", "href": url})
        self.assertEqual(self.rows()[0]["state"], "sent")

    def test_migration_backup_keeps_history_and_is_repeatable(self):
        with storage.connection(self.backup, read_only=True) as before, storage.connection(read_only=True) as after:
            self.assertFalse(daily_digest.has_table(before))
            self.assertTrue(daily_digest.has_table(after))
            for name, in before.execute("SELECT name FROM sqlite_schema WHERE type='table'"):
                sql = f'SELECT * FROM "{name}" ORDER BY rowid'
                self.assertEqual(before.execute(sql).fetchall(), after.execute(sql).fetchall())
        self.assertFalse(daily_digest.migrate(self.db, self.backup.with_name("unused.sqlite3")))

    def test_rich_event_only_links_origin_and_omits_invalid_url(self):
        url = "https://ljsca.shggzy.com/gqcgzbgg/9196222?cExt=1&isIndex="
        item = dict(title="消防采购", kind="招标", url="https://example.invalid/project", source_url=url)
        post = fit_feishu_post("新标讯", item, source_name=None, clock=None)
        self.assertEqual(post["post"]["zh_cn"]["content"][-1], [{"tag": "a", "text": "查看原文", "href": url}])
        for invalid in ("javascript:alert(1)", "https://", "https://x.invalid/\\bad", "https://user@x.invalid/"):
            post = fit_feishu_post("新标讯", dict(item, source_url=invalid), source_name=None, clock=None)
            self.assertNotIn("查看原文", json.dumps(post, ensure_ascii=False))
        oversized = dict(item, source_url="https://a.invalid/" + "x" * 17000)
        huge = daily_digest.compose(self.now.date(), [oversized])
        self.assertEqual(len(huge), 1)
        self.assertTrue(fits_post(huge[0]))
        event = fit_feishu_post("新标讯", oversized, source_name=None, clock=None)
        self.assertTrue(fits_post(event))
        self.assertEqual(event["post"]["zh_cn"]["content"][-1], [{"tag": "text", "text": "原文链接过长"}])
