import asyncio
import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, patch

import collector
import monitor
import storage


ROW = dict(url="https://example.org/a", title="消防设备采购公告", kind="招标",
           publication_authoritative=True, published="2026-12-03T14:00:00+08:00",
           published_precision="time", silent=False)
SOURCE = {"id": "example", "region": "浙江"}
BODY = "<article>采购项目编号：P-1<br>采购人：采购单位<br>采购预算：10万元<br>采购需求：消防设备多批次采购及设备配套服务。</article>"


class DetailReuseTests(unittest.IsolatedAsyncioTestCase):
    async def fetch_pair(self, other, channel_other=None):
        calls = []

        async def page(url):
            calls.append(url)
            await asyncio.sleep(0)
            return BODY, url

        fetcher = AsyncMock()
        fetcher.page = page
        with patch.object(collector, "extract", wraps=collector.extract) as parse:
            one, two = await asyncio.gather(
                monitor.fetch_detail_work(fetcher, ROW, SOURCE, {}, "a", "latest_body"),
                monitor.fetch_detail_work(fetcher, other, SOURCE, channel_other or {}, "b", "history_body"))
            return one, two, len(calls), parse.call_count

    async def test_exact_concurrent_input_saves_request_and_parse(self):
        first, second, request_count, parse_count = await self.fetch_pair(ROW.copy())
        self.assertEqual((request_count, parse_count), (1, 1))
        self.assertEqual(first, second)
        first["evidence"].clear()
        self.assertTrue(second["evidence"])
        self.assertFalse(monitor.DETAIL_INFLIGHT)

    async def test_conflicting_version_or_intent_never_shares(self):
        for inputs in (dict(ROW, silent=True),
                       dict(ROW, published="2026-12-03T15:00:00+08:00"),
                       dict(ROW, published_precision="date"),
                       dict(ROW, number="another-context")):
            with self.subTest(inputs=inputs):
                _, _, requests, parses = await self.fetch_pair(inputs)
                self.assertEqual((requests, parses), (2, 2))

    async def test_a_later_same_url_visit_can_see_source_revision(self):
        fetcher = AsyncMock()
        fetcher.page.side_effect = [(BODY, ROW["url"]), (BODY.replace("10万元", "20万元"), ROW["url"])]
        first = await monitor.fetch_detail_work(fetcher, ROW, SOURCE, {}, "a", "latest_body")
        second = await monitor.fetch_detail_work(fetcher, ROW, SOURCE, {}, "a", "body_review")
        self.assertEqual(fetcher.page.await_count, 2)
        self.assertNotEqual(first["body_input_hash"], second["body_input_hash"])
        self.assertNotEqual(first["budget"], second["budget"])

    def test_old_or_revised_body_and_changed_manifest_cannot_reuse_pdf_evidence(self):
        base = dict(ROW, attachments=["https://example.org/a.pdf"], buyer="",
                    budget=None, deadline=None, evidence={}, body_input_hash="body", parser_revision=monitor.PARSER_REVISION)
        old = dict(base, buyer="甲单位", buyer_attachment=base["attachments"][0],
                   attachment_checked_at=monitor.stamp())
        for item in (dict(base, body_input_hash="new"), dict(base, attachments=["https://example.org/b.pdf"]),
                     dict(base, parser_revision=0), dict(base, body_input_hash=None), dict(base)):
            with self.subTest(item=item):
                monitor.reuse_attachment_fields(item, old)
                self.assertFalse(item["buyer"])
                self.assertNotIn("attachment_checked_at", item)


    async def test_identical_attachments_share_pdf_and_parse_without_merging_jobs(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(storage, "DB", Path(folder) / "test.sqlite3"):
            storage.initialize()
            item = collector.extract(BODY.replace("采购人：采购单位<br>采购预算：10万元<br>", "") +
                                     '<a href="/采购.pdf">文件.pdf</a>', ROW, "浙江")
            item.update(fetched_at=monitor.stamp(), parser_revision=monitor.PARSER_REVISION,
                        attachments=["https://example.org/采购.pdf"])
            row = dict(attachment_check=True, fetched_at=item["fetched_at"], published=item["published"], silent=True)
            with storage.connection() as db:
                storage.ingest(db, item, SOURCE["id"], silent=True)
                for channel in ("a", "b"):
                    db.execute("INSERT INTO detail_jobs(channel,url,data,priority,first_found,next_try) VALUES(?,?,?,2,?,?)",
                               (channel, ROW["url"], storage.encode(row), monitor.stamp(), monitor.stamp()))
                jobs = db.execute("SELECT * FROM detail_jobs ORDER BY channel").fetchall()

            async def pdf(_url):
                await asyncio.sleep(0)
                return "采购单位：目标消防站\n预算金额：80万元\n递交截止时间：2030年12月8日 09:30"

            fetcher = AsyncMock(collection_guard=None)
            fetcher.pdf.side_effect = pdf
            config = dict.fromkeys(("FEISHU_WEBHOOK", "FEISHU_SECRET", "EVENT_WEBHOOK", "EVENT_SECRET"), "")
            with patch.object(collector, "parse_fields", wraps=collector.parse_fields) as parse:
                await asyncio.gather(*(monitor.process_attachments(fetcher, job, row, config) for job in jobs))
            self.assertEqual((fetcher.pdf.await_count, parse.call_count), (1, 1))
            with storage.connection() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs").fetchone()[0], 0)
                self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)
                saved = json.loads(db.execute("SELECT data FROM notices").fetchone()[0])
                self.assertEqual((saved["budget"], saved["buyer"]), (800000, "目标消防站"))
                self.assertTrue(saved["deadline"])
