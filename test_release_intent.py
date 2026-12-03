import asyncio
from datetime import timedelta
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import monitor
from collector import FujianDetailUnavailable
import storage
from test_detail_reuse import BODY, ROW, SOURCE
from collector import extract


CONFIG = dict(FEISHU_WEBHOOK="", FEISHU_SECRET="", EVENT_WEBHOOK="", EVENT_SECRET="")


class ReleaseIntentTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(storage, "DB", Path(folder) / "test.sqlite3"))
        storage.initialize()

    def enqueue(self, channel, silent, row=ROW):
        with storage.connection() as db:
            monitor.enqueue(db, channel, [row], storage.stamp(), 1 if silent else 0, silent=silent)
            return db.execute("SELECT * FROM detail_jobs WHERE channel=?", (channel,)).fetchone()

    def events(self):
        with storage.connection(read_only=True) as db:
            return [row[0] for row in db.execute("SELECT kind FROM events ORDER BY id")]

    async def test_silent_first_cannot_consume_live_intent(self):
        fetcher = AsyncMock(collection_guard=None)
        fetcher.page.return_value = BODY, ROW["url"]
        await monitor.process_detail(fetcher, self.enqueue("history", True), SOURCE, {}, CONFIG)
        self.assertEqual(self.events(), [])
        job = self.enqueue("live", False)
        self.assertIsNotNone(job)
        await monitor.process_detail(fetcher, job, SOURCE, {}, CONFIG)
        self.assertEqual(self.events(), ["新标讯"])
        self.assertIsNone(self.enqueue("live", False))

    async def test_parallel_silent_finishes_first_with_distinct_contexts(self):
        entered, release = asyncio.Event(), asyncio.Event()
        live, history = self.enqueue("live", False), self.enqueue("history", True)
        fetcher = AsyncMock(collection_guard=None)

        async def delayed(url):
            entered.set()
            await release.wait()
            return BODY, url

        fetcher.page.side_effect = delayed
        current = asyncio.create_task(monitor.process_detail(fetcher, live, SOURCE, {"detail_selector": "article"}, CONFIG))
        await entered.wait()
        history_fetcher = AsyncMock(collection_guard=None)
        history_fetcher.page.return_value = BODY, ROW["url"]
        await monitor.process_detail(history_fetcher, history, SOURCE, {}, CONFIG)
        self.assertEqual(self.events(), [])
        release.set()
        await current
        self.assertEqual(self.events(), ["新标讯"])

    async def test_live_first_with_silent_attachment_retains_existing_eligibility(self):
        row = dict(ROW, published=storage.stamp())
        fetcher = AsyncMock(collection_guard=None)
        fetcher.page.return_value = ("<article>采购项目编号：P-1<br>采购需求：消防设备采购及全国配送等要求。"
                                     "<a href='/p.pdf'>文件.pdf</a></article>", ROW["url"])
        with storage.connection() as db:
            db.execute("UPDATE rules SET data=?", (storage.encode(dict(storage.rule(db), buyer="目标消防站")),))
        live, history = self.enqueue("live", False, row), self.enqueue("history", True, row)
        await monitor.process_detail(fetcher, live, SOURCE, {}, CONFIG)
        self.assertEqual(self.events(), [])
        await monitor.process_detail(fetcher, history, SOURCE, {}, CONFIG)
        deadline = storage.now() + timedelta(hours=23)
        fetcher.pdf.return_value = f"采购单位：目标消防站\n预算金额：80万元\n递交截止时间：{deadline:%Y年%m月%d日 %H:%M}"
        with storage.connection() as db:
            attachment = db.execute("SELECT * FROM detail_jobs WHERE channel='history'").fetchone()
        await monitor.process_detail(fetcher, attachment, SOURCE, {}, CONFIG)
        self.assertEqual(self.events(), ["新标讯"])
        with storage.connection() as db:
            storage.reminders(db, ())
            self.assertEqual(db.execute("SELECT count(*) FROM projects WHERE subscribed=1").fetchone()[0], 1)
        self.assertEqual(self.events(), ["新标讯", "截止预警"])


    async def test_live_first_and_duplicate_channels_do_not_replay(self):
        fetcher = AsyncMock(collection_guard=None)
        fetcher.page.return_value = BODY, ROW["url"]
        live, history = self.enqueue("live", False), self.enqueue("history", True)
        await monitor.process_detail(fetcher, live, SOURCE, {}, CONFIG)
        await monitor.process_detail(fetcher, history, SOURCE, {}, CONFIG)
        self.assertIsNone(self.enqueue("third", False))
        self.assertEqual(self.events(), ["新标讯"])

    async def test_old_silent_record_and_older_than_live_baseline_never_replay(self):
        fetcher = AsyncMock(collection_guard=None)
        fetcher.page.return_value = BODY, ROW["url"]
        with storage.connection() as db:
            old = extract(BODY, ROW, SOURCE["region"])
            storage.ingest(db, old, SOURCE["id"], silent=True)
        await monitor.process_detail(fetcher, self.enqueue("live", False), SOURCE, {}, CONFIG)
        self.assertEqual(self.events(), [])
        new_url = dict(ROW, url=ROW["url"] + "-second")
        fetcher.page.return_value = BODY.replace("P-1", "P-2"), new_url["url"]
        await monitor.process_detail(fetcher, self.enqueue("history", True, new_url), SOURCE, {}, CONFIG)
        with storage.connection() as db:
            monitor.write_state(db, "live", {"baseline": (storage.now() + timedelta(days=1)).isoformat()})
        await monitor.process_detail(fetcher, self.enqueue("live", False, new_url), SOURCE, {}, CONFIG)
        self.assertEqual(self.events(), [])

    async def test_unchanged_pdf_url_can_observe_new_bytes_after_expiry(self):
        row = dict(ROW, published=storage.stamp())
        fetcher = AsyncMock(collection_guard=None)
        fetcher.page.return_value = ("<article>采购项目编号：P-1<br>采购需求：消防设备采购及全国配送等要求。"
                                     "<a href='/p.pdf'>文件.pdf</a></article>", ROW["url"])
        clock = storage.now()
        deadline = clock + timedelta(days=3)

        async def capture(channel):
            await monitor.process_detail(fetcher, self.enqueue(channel, True, row), SOURCE, {}, CONFIG)
            with storage.connection() as db:
                return db.execute("SELECT * FROM detail_jobs WHERE channel=?", (channel,)).fetchone()

        with patch.object(storage, "now", side_effect=lambda: clock), patch.object(monitor, "now", side_effect=lambda: clock):
            fetcher.pdf.return_value = f"采购单位：目标消防站\n预算金额：80万元\n递交截止时间：{deadline:%Y年%m月%d日 %H:%M}"
            await monitor.process_detail(fetcher, await capture("first"), SOURCE, {}, CONFIG)
            clock += timedelta(hours=23)
            self.assertIsNone(await capture("within_cache"))
            self.assertEqual(fetcher.pdf.await_count, 1)
            clock += timedelta(hours=2)
            fetcher.pdf.return_value = fetcher.pdf.return_value.replace("80万元", "95万元")
            await monitor.process_detail(fetcher, await capture("after_cache"), SOURCE, {}, CONFIG)
            self.assertEqual(fetcher.pdf.await_count, 2)
            self.assertEqual(fetcher.pdf.await_args_list[0], fetcher.pdf.await_args_list[1])
        with storage.connection() as db:
            self.assertEqual(db.execute("SELECT json_extract(data,'$.budget') FROM notices").fetchone()[0], 950000)
            self.assertEqual(db.execute("SELECT json_extract(data,'$.budget') FROM projects").fetchone()[0], 800000)
        self.assertEqual(self.events(), [])

    async def test_shared_owner_cancellation_allows_waiter_to_retry_and_release_entry(self):
        owner_started, blocking = asyncio.Event(), asyncio.Event()
        async def owner_work():
            owner_started.set()
            await blocking.wait()
        retry = AsyncMock(return_value="from waiter")
        owner = asyncio.create_task(monitor.share_detail_work("fixed-key", owner_work, "a", "latest_body"))
        await owner_started.wait()
        waiter = asyncio.create_task(monitor.share_detail_work("fixed-key", retry, "b", "latest_body"))
        await asyncio.sleep(0)
        owner.cancel()
        self.assertIsInstance((await asyncio.gather(owner, return_exceptions=True))[0], asyncio.CancelledError)
        self.assertEqual(await waiter, "from waiter")
        retry.assert_awaited_once()
        self.assertFalse(monitor.DETAIL_INFLIGHT)

    async def test_shared_failure_is_retriable_and_waiter_cancellation_leaves_owner(self):
        started, finish = asyncio.Event(), asyncio.Event()
        async def failing():
            started.set()
            await finish.wait()
            raise ValueError("mock failure")
        retry = AsyncMock(return_value="retry")
        owner = asyncio.create_task(monitor.share_detail_work("key", failing, "a", "latest_body"))
        await started.wait()
        waiter = asyncio.create_task(monitor.share_detail_work("key", retry, "b", "latest_body"))
        cancelled = asyncio.create_task(monitor.share_detail_work("key", retry, "c", "latest_body"))
        await asyncio.sleep(0)
        cancelled.cancel()
        self.assertIsInstance((await asyncio.gather(cancelled, return_exceptions=True))[0], asyncio.CancelledError)
        self.assertFalse(owner.done())
        finish.set()
        result = await asyncio.gather(owner, waiter, return_exceptions=True)
        self.assertTrue(all(isinstance(error, ValueError) for error in result))
        retry.assert_not_awaited()
        self.assertEqual(await monitor.share_detail_work("key", retry, "b", "latest_body"), "retry")
        self.assertFalse(monitor.DETAIL_INFLIGHT)


    async def test_fujian_throttles_search_but_never_skips_body_or_drops_task(self):
        source = dict(SOURCE, id="fj-gg")
        with patch.object(monitor, "detail_body", side_effect=FujianDetailUnavailable("mock shell", "portal_shell")) as body:
            for attempts in (0, 1, 2, 8):
                with storage.connection() as db:
                    monitor.enqueue(db, "fj-gg-purchase", [ROW], storage.stamp(), 0)
                    db.execute("UPDATE detail_jobs SET attempts=?", (attempts,))
                    job = db.execute("SELECT * FROM detail_jobs").fetchone()
                await monitor.process_detail(AsyncMock(collection_guard=None), job, source, {}, CONFIG)
                with storage.connection() as db:
                    saved = db.execute("SELECT attempts,next_try,priority FROM detail_jobs").fetchone()
                    self.assertEqual((saved["attempts"], saved["priority"]), (attempts + 1, 0))
                    self.assertGreater(saved["next_try"], storage.stamp())
                    self.assertFalse(db.execute("SELECT 1 FROM notices").fetchone())
            self.assertEqual([call.args[1]["_fujian_recovery"] for call in body.await_args_list],
                             [True, True, False, True])

    async def test_dispatch_reclaims_slot_after_error_cancellation_and_timeout(self):
        with storage.connection() as db:
            for index in range(7):
                monitor.enqueue(db, "active", [dict(ROW, url=f"{ROW['url']}/{index}")], storage.stamp(), 0)
        launched, snapshots = [], []
        async def job(row, *_):
            launched.append(row["url"])
            with storage.connection() as db:
                db.execute("DELETE FROM detail_jobs WHERE channel=? AND url=?", (row["channel"], row["url"]))
            if row["url"].endswith("/0"):
                raise ValueError("mock failure")
            if row["url"].endswith("/1"):
                raise asyncio.CancelledError
            if row["url"].endswith("/2"):
                raise TimeoutError
        ticks = 0
        original_sleep = asyncio.sleep
        async def sleep(_):
            nonlocal ticks
            ticks += 1
            await original_sleep(0)
            if ticks >= 3:
                raise asyncio.CancelledError
        def observe(_phase, active, _period):
            snapshots.append(len(active))
        with (patch.object(monitor, "enabled_channels", return_value={"active": (SOURCE, {})}),
              patch.object(monitor, "settings", return_value=CONFIG),
              patch.object(monitor, "run_detail_job", side_effect=job),
              patch.object(monitor.asyncio, "sleep", side_effect=sleep),
              patch.object(monitor.observation, "scheduler", side_effect=observe)):
            with self.assertLogs("monitor", level="ERROR"), self.assertRaises(asyncio.CancelledError):
                await monitor.schedule_details()
        self.assertEqual(snapshots, [4, 3, 0])
        self.assertEqual(len(set(launched)), 7)
