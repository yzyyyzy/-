
import asyncio
from contextlib import ExitStack
import subprocess
import types
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import dated_scan
import monitor
import storage

KEY = "zj-cg-notice"
CHANNEL = dict(adapter="zj-procurement", code="fixture", url="https://example.org", kind="招标")
DAY = datetime(2026, 12, 3, tzinfo=storage.TZ).date()
START = dated_scan.day_start(DAY)
CLOCK = START + timedelta(hours=13)


def posting(identifier, hour=8):
    return dict(title=f"消防设备采购公告{identifier}", url=f"https://example.org/detail?articleId={identifier}",
                published=storage.stamp(START + timedelta(hours=hour)), published_precision="time")


class Replay:
    """The list contents are the truth. The collector only sees each requested page."""
    def __init__(self, module=dated_scan):
        self.module = module
        self.clock = CLOCK
        self.rows = []
        self.calls = []
        self.exposed = set()
        self.inject = None

    async def page(self, fetcher, channel, index, lower, upper, *, with_total):
        self.calls.append(index + 1)
        if self.inject:
            self.inject(self, index)
        rows = self.rows[index * 2:index * 2 + 2]
        self.exposed.update(record["url"] for record in rows)
        return rows, (index + 1) * 2 >= len(self.rows), len(self.rows)

    async def advance(self, **opts):
        self.clock += timedelta(minutes=2)
        return await self.module.advance(object(), KEY, CHANNEL, DAY, enqueue=monitor.enqueue,
                                         on_close=monitor.close_dated_window, write_state=monitor.write_state, **opts)

    def context(self, db):
        stack = ExitStack()
        stack.enter_context(patch.object(storage, "DB", db))
        stack.enter_context(patch.object(storage, "now", side_effect=lambda: self.clock))
        stack.enter_context(patch.object(self.module, "now", side_effect=lambda: self.clock))
        stack.enter_context(patch.object(self.module, "dated_procurement_page", side_effect=self.page))
        return stack

    def setup(self):
        storage.initialize()
        with storage.connection() as db:
            monitor.add_backfill(db, KEY, storage.stamp(START), storage.stamp(CLOCK), True)

    def state(self):
        with storage.connection(read_only=True) as db:
            row = db.execute("SELECT * FROM dated_list_scans").fetchone()
            queued = {r[0] for r in db.execute("SELECT url FROM detail_jobs")}
            covered = db.execute("SELECT count(*) FROM dated_list_coverage").fetchone()[0]
            jobs = db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0]
            return dict(row) if row else {}, queued, covered, jobs


class DatedProgressTests(unittest.IsolatedAsyncioTestCase):
    def run_replay(self, replay=None):
        replay = replay or Replay()
        folder = self.enterContext(TemporaryDirectory())
        self.enterContext(replay.context(Path(folder) / "fixture.sqlite"))
        replay.setup()
        return replay

    async def test_tail_growth_with_independently_rechecked_prefix_matches_truth(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(4)]
        await r.advance()
        r.rows += [posting(4), posting(5)]
        await r.advance()
        progress, _, covered, _ = r.state()
        self.assertEqual((progress["generation"], progress["confirmed_page"], covered), (1, 2, 0))
        await r.advance()
        progress, queued, covered, jobs = r.state()
        self.assertEqual((progress["generation"], progress["confirmed_page"], covered, jobs), (1, 3, 1, 0))
        self.assertEqual(queued, {x["url"] for x in r.rows})
        self.assertEqual(r.calls, [1, 1, 2, 2, 3, 1])

    async def test_tied_permutations_stay_inside_their_pages_and_do_not_reset(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(6)]
        for _ in range(3):
            await r.advance()
            r.rows[:2] = reversed(r.rows[:2])
        scan, queued, covered, _ = r.state()
        self.assertEqual((scan["generation"], scan["confirmed_page"], covered), (1, 3, 1))
        self.assertEqual(queued, r.exposed)

    async def test_older_prefix_not_reused_after_continuation_anchor_moves(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(8)]
        await r.advance()
        await r.advance()
        r.rows = [posting("newer", 12), *r.rows[:5], posting("middle", 7), *r.rows[5:]]
        await r.advance()
        scan, queued, covered, jobs = r.state()
        self.assertEqual((scan["generation"], scan["confirmed_page"], covered, jobs), (2, 1, 0, 1))
        self.assertEqual(r.calls[-2:], [2, 1])
        # A real restart preserves committed page 1 and all previously discovered candidates.
        dated_scan.LOCKS.clear()
        for _ in range(6):
            await r.advance()
        scan, queued, covered, _ = r.state()
        self.assertEqual((covered, scan["complete"]), (1, 1))
        self.assertEqual(queued, r.exposed)

    async def test_terminal_head_conflict_reuses_returned_head_and_keeps_transient_candidate(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(4)]
        await r.advance()
        def drift(replay, index):
            if len(replay.calls) == 4:
                replay.rows = [posting("replacement", 12), *replay.rows[1:3], posting("replacement-tail", 7)]
        r.inject = drift
        await r.advance()
        scan, queued, covered, jobs = r.state()
        self.assertEqual((scan["generation"], scan["confirmed_page"], covered, jobs), (2, 1, 0, 1))
        self.assertEqual(queued, r.exposed)
        await r.advance()
        self.assertEqual(r.state()[1], r.exposed)
        self.assertEqual(r.state()[2], 1)

    async def test_same_total_middle_replacement_never_closes_old_membership(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(8)]
        for _ in range(3):
            await r.advance()
        r.rows[2] = posting("retroactive", 8)
        await r.advance()
        self.assertEqual(r.state()[2:], (0, 1))
        # The stored verification cursor still requires the middle page after restart.
        dated_scan.LOCKS.clear()
        await r.advance()
        self.assertEqual(r.state()[2:], (0, 1))
        for _ in range(5):
            await r.advance()
        self.assertEqual(r.state()[2:], (1, 0))
        self.assertEqual(r.state()[1], r.exposed)
        with storage.connection(read_only=True) as db:
            self.assertEqual({x[0] for x in db.execute("SELECT url FROM dated_scan_notices")},
                             {x["url"] for x in r.rows})

    async def test_cross_page_duplicate_does_not_prove_coverage(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(4)]
        await r.advance()
        r.rows[2] = r.rows[1]
        await r.advance()
        self.assertEqual(r.state()[2:], (0, 1))
        self.assertEqual(r.state()[1], r.exposed)

    async def test_tied_cross_page_member_change_cannot_continue_blindly(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(6)]
        await r.advance()
        await r.advance()
        r.rows[1], r.rows[2] = r.rows[2], r.rows[1]
        await r.advance()
        scan, queued, covered, _ = r.state()
        self.assertEqual((scan["generation"], scan["confirmed_page"], covered), (2, 1, 0))
        self.assertEqual(queued, r.exposed)

    async def test_valid_response_before_later_network_failure_preserves_candidates_only(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(4)]
        await r.advance()

        def disconnect(replay, index):
            if len(replay.calls) == 4:
                raise TimeoutError("mock failure reading final head")

        r.inject = disconnect
        await r.advance()
        self.assertEqual(r.state()[1], r.exposed)
        self.assertEqual(r.state()[2:], (0, 1))
        self.assertEqual(r.state()[0]["confirmed_page"], 1)
        await r.advance()
        self.assertEqual(r.state()[2:], (1, 0))

    async def test_failed_commit_leaves_no_new_page_or_candidate(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(4)]
        def abort(*args, **kwargs):
            raise RuntimeError("fixture interruption before commit")
        with patch.object(monitor, "enqueue", side_effect=abort):
            await r.advance()
        scan, queued, covered, jobs = r.state()
        self.assertEqual((scan["confirmed_page"], queued, covered, jobs), (0, set(), 0, 1))
        await r.advance()
        await r.advance()
        self.assertEqual(r.state()[1], {x["url"] for x in r.rows})

    async def test_realtime_refresh_reuses_same_verified_prefix_and_keeps_intent(self):
        r = self.run_replay()
        r.rows = [posting(i) for i in range(5)]
        await r.advance()
        # The second window covers only two candidate times; independently choose its latest intent.
        r.rows[2:4] = [posting(i, 9) for i in range(2, 4)]
        with storage.connection() as db:
            db.execute("INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try) "
                       "VALUES(?,?,?,0,'{}',?)", (KEY, storage.stamp(START + timedelta(hours=9)),
                                                 storage.stamp(CLOCK), storage.stamp(CLOCK)))
            live = db.execute("SELECT * FROM backfill_jobs WHERE silent=0").fetchone()
        await r.advance(refresh=True, live_job=dated_scan.job_identity(live))
        self.assertEqual(r.calls, [1, 1, 2])
        with storage.connection() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs WHERE priority=0 AND "
                                        "json_extract(data,'$.silent')=0").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs WHERE json_extract(data,'$.silent')=1").fetchone()[0], 2)


async def compare(base_ref="10331f3"):
    legacy = types.ModuleType("legacy_dated_scan")
    exec(compile(subprocess.check_output(["git", "show", base_ref + ":dated_scan.py"]), "baseline", "exec"), vars(legacy))
    result = {}
    for kind in ("stable", "tail_growth", "head_growth"):
        for version, module in (("old", legacy), ("new", dated_scan)):
            with TemporaryDirectory() as folder:
                r = Replay(module)
                with r.context(Path(folder) / "fixture.sqlite"):
                    r.setup()
                    r.rows = [posting(i) for i in range(4 if kind == "tail_growth" else 6)]
                    for turn in range(18):
                        last_change = 1 if kind == "tail_growth" else 4
                        if 1 <= turn <= last_change and kind != "stable":
                            at = 0 if kind == "head_growth" else len(r.rows)
                            r.rows.insert(at, posting(f"new-{turn}", 12 if at == 0 else 7))
                        await r.advance()
                        if r.state()[2] and (turn >= last_change or kind == "stable"):
                            break
                    scan, queued, covered, jobs = r.state()
                    result[kind, version] = dict(requests=len(r.calls), confirmed_pages=scan["confirmed_page"],
                                                 generation=scan["generation"], missing_observed=len(r.exposed-queued),
                                                 missing_final=len({x["url"] for x in r.rows}-queued),
                                                 coverage=covered, jobs=jobs)
    return result


if __name__ == "__main__":
    for key, row in asyncio.run(compare()).items():
        print(key, row)
