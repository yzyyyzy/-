import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from collector import scan_list


CHANNEL = dict(adapter="xm-purchase", kind="招标", url="https://example.invalid/", data_type="1")
CUTOFF = datetime.fromisoformat("2026-12-03T00:00:00+08:00")


def record(identifier, date="2026-12-03"):
    return dict(projid=identifier, pubdatetime=date, publishtime=date,
                stage="1", projname=f"采购公告{identifier}")


def page(total, records):
    return httpx.Response(200, request=httpx.Request("POST", CHANNEL["url"]),
                          json=dict(code=200, totalNum=total, data=records))


class StructuredCompletionTests(unittest.IsolatedAsyncioTestCase):
    async def scan(self, responses, cursor, limit=2, on_page=None):
        post = AsyncMock(side_effect=responses)
        fetcher = SimpleNamespace(http=SimpleNamespace(post=post))
        with patch("collector.asyncio.sleep", new_callable=AsyncMock):
            rows, incomplete = await scan_list(fetcher, CHANNEL, CUTOFF, page_limit=limit,
                                               cursor=cursor, on_page=on_page)
        return rows, incomplete, [call.kwargs["json"]["pageNum"] for call in post.await_args_list]

    async def test_old_first_page_does_not_close_window(self):
        old = [record(i, "2026-12-02") for i in range(10)]
        rows, incomplete, requests = await self.scan([page(11, old), page(11, [record(10)])], {})
        self.assertEqual(requests, [1, 2])
        self.assertEqual([row["title"] for row in rows], ["采购公告10"])
        self.assertFalse(incomplete)

    async def test_bad_first_page_and_real_empty(self):
        cursor = {}
        _, incomplete, _ = await self.scan([page(1, [{"projname": "无身份"}])], cursor)
        self.assertTrue(incomplete)
        self.assertIn("无效记录", cursor["blocked"])
        self.assertNotIn("confirmed_page", cursor)
        rows, incomplete, _ = await self.scan([page(0, [])], {})
        self.assertEqual(rows, [])
        self.assertFalse(incomplete)

    async def test_partial_page_keeps_prior_checkpoint_and_recovers(self):
        first = page(12, [record(i) for i in range(10)])
        saved = []
        cursor = {}
        _, incomplete, _ = await self.scan(
            [first, page(12, [record(10), {"projname": "无身份"}])], cursor,
            on_page=lambda rows: saved.append(([row["title"] for row in rows], cursor.copy())))
        self.assertTrue(incomplete)
        self.assertEqual(saved[-1][0], ["采购公告10"])
        self.assertEqual(saved[-1][1]["confirmed_page"], 0)
        self.assertEqual(cursor["confirmed_page"], 0)
        restored = dict(saved[-1][1])
        rows, incomplete, requests = await self.scan(
            [first, page(12, [record(10), record(11)])], restored, limit=1)
        self.assertEqual(requests, [1, 2])
        self.assertFalse(incomplete)
        self.assertEqual(len(rows), 12)

    async def test_total_change_restarts_from_head(self):
        first = [record(i) for i in range(10)]
        cursor = {}
        await self.scan([page(11, first)], cursor, limit=1)
        _, incomplete, requests = await self.scan([page(12, first), page(12, [record(10), record(11)])],
                                                  cursor, limit=1)
        self.assertTrue(incomplete)
        self.assertEqual(requests, [1])
        self.assertNotIn("confirmed_page", cursor)
        self.assertIn("总数", cursor["blocked"])

    async def test_repeated_and_missing_pages_never_close(self):
        first = [record(i) for i in range(10)]
        for suffix in (page(20, first), page(20, []), page(20, first[:5])):
            with self.subTest(response=suffix.json()):
                cursor = {}
                _, incomplete, requests = await self.scan([page(20, first), suffix], cursor)
                self.assertTrue(incomplete)
                self.assertEqual(requests, [1, 2])
                self.assertEqual(cursor["confirmed_page"], 0)
                self.assertIn("blocked", cursor)
