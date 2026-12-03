
import asyncio
import unittest
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import dated_scan
import monitor
import storage
from test_p11_progress import CHANNEL, DAY, KEY, Replay, START, posting


class WindowReuseTests(unittest.IsolatedAsyncioTestCase):
    def fixture(self):
        replay = Replay()
        root = self.enterContext(TemporaryDirectory())
        self.enterContext(replay.context(Path(root) / "windows.sqlite"))
        replay.setup()
        return replay

    async def concurrent_refresh(self, replay, *, fail=False, other_channel=CHANNEL):
        entered, release = asyncio.Event(), asyncio.Event()
        requests = 0

        async def page(fetcher, channel, index, lower, upper, **kwargs):
            nonlocal requests
            requests += 1
            if requests == 1:
                entered.set()
                await release.wait()
            return await replay.page(fetcher, channel, index, lower, upper, **kwargs)

        def apply(*args, **kwargs):
            if fail and requests == 1:
                raise RuntimeError("fixture rollback")
            return original(*args, **kwargs)

        original = dated_scan.apply_pages
        with (patch.object(dated_scan, "dated_procurement_page", side_effect=page),
              patch.object(dated_scan, "apply_pages", side_effect=apply)):
            one = asyncio.create_task(replay.advance(refresh=True))
            await entered.wait()
            two = asyncio.create_task(dated_scan.advance(object(), KEY, other_channel, DAY, refresh=True,
                                      enqueue=monitor.enqueue, on_close=monitor.close_dated_window,
                                      live_job=(-1, KEY, "", "") if fail else None,
                                      write_state=monitor.write_state))
            await asyncio.sleep(0)
            release.set()
            result = await asyncio.gather(one, two)
        return requests, result

    async def test_concurrent_same_query_reuses_one_head_and_preserves_window_resume(self):
        r = self.fixture()
        r.rows = [posting("one")]
        await r.advance()
        r.clock += timedelta(hours=2)
        with storage.connection() as db:
            db.execute("INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try) "
                       "VALUES(?,?,?,1,'{}',?)", (KEY, storage.stamp(START), storage.stamp(r.clock), storage.stamp(r.clock)))
            db.execute("INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try) "
                       "VALUES(?,?,?,0,'{}',?)", (KEY, storage.stamp(START + timedelta(seconds=1)),
                                                 storage.stamp(r.clock), storage.stamp(r.clock)))
        r.rows.insert(0, posting("later", 14))
        requests, result = await self.concurrent_refresh(r)
        self.assertEqual(requests, 1)
        self.assertTrue(all(row[0] for row in result))
        self.assertEqual(r.state()[3], 0)
        with storage.connection(read_only=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs WHERE json_extract(data,'$.silent')=0").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM dated_scan_attempts WHERE checks LIKE '%shared_head%'").fetchone()[0], 1)

    async def test_incompatible_fingerprint_does_not_share(self):
        r = self.fixture()
        r.rows = [posting("one")]
        await r.advance()
        requests, _ = await self.concurrent_refresh(r, other_channel=dict(CHANNEL, code="different"))
        self.assertEqual(requests, 2)

    async def test_rolled_back_page_cannot_be_reused(self):
        r = self.fixture()
        r.rows = [posting("one")]
        await r.advance()
        requests, result = await self.concurrent_refresh(r, fail=True)
        self.assertEqual(requests, 2)
        self.assertIsNone(result[0][0])
        self.assertIsNotNone(result[1][0])

    async def test_serial_refresh_and_restart_never_use_prior_head(self):
        r = self.fixture()
        r.rows = [posting("one")]
        await r.advance()
        await r.advance(refresh=True)
        dated_scan.LOCKS.clear()
        await r.advance(refresh=True)
        self.assertEqual(r.calls, [1, 1, 1])

    async def test_shared_head_keeps_remaining_verification_budget_and_cross_day_gap(self):
        r = self.fixture()
        r.rows = [posting(str(n)) for n in range(8)]
        for _ in range(5):
            await r.advance()
        with storage.connection() as db:
            db.execute("INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try) "
                       "VALUES(?,?,?,1,'{}',?)", (KEY, storage.stamp(START),
                                                 storage.stamp(START + timedelta(days=1, hours=1)), storage.stamp(r.clock)))
        before = len(r.calls)
        requests, _ = await self.concurrent_refresh(r)
        self.assertEqual(requests, 5)
        self.assertEqual(r.calls[before:], [1, 4, 2, 4, 3])
        with storage.connection() as db:
            job = db.execute("SELECT * FROM backfill_jobs").fetchone()
            missing = dated_scan.first_uncovered(job, dated_scan.job_progress(db, job["id"], dated_scan.fingerprint(CHANNEL)))
            self.assertEqual(missing[1].date(), DAY)
            self.assertGreater(missing[0], r.clock - timedelta(minutes=3))
