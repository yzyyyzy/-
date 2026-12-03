
import unittest
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import dated_scan
import storage
from test_p11_progress import CHANNEL, DAY, KEY, Replay, START, posting


class DatedInvalidationTests(unittest.IsolatedAsyncioTestCase):
    def fixture(self):
        r = Replay()
        folder = self.enterContext(TemporaryDirectory())
        self.enterContext(r.context(Path(folder) / "coverage.sqlite"))
        r.setup()
        return r

    def invalidated(self):
        with storage.connection(read_only=True) as db:
            return [dict(row) for row in db.execute(
                "SELECT generation,lower_bound,upper_bound FROM dated_coverage_invalidations ORDER BY generation")]

    def detail(self, clock):
        with storage.connection(read_only=True) as db:
            return dated_scan.coverage_detail(db, KEY, CHANNEL, DAY, clock, source="zj-cg")

    async def test_verified_complete_response_keeps_older_independent_proof(self):
        r = self.fixture()
        r.rows = [posting("early")]
        await r.advance()
        # Establish a later full proof while the first interval was still unchanged.
        r.clock = START + timedelta(hours=15)
        r.rows.insert(0, posting("new", 14))
        await r.advance(refresh=True)
        self.assertEqual(self.invalidated(), [])
        self.assertEqual(r.state()[2:], (2, 0))
        dated_scan.LOCKS.clear()
        combined = self.detail(r.clock + timedelta(seconds=1))
        self.assertEqual({e["generation"] for e in combined["confirmed"][0]["evidence"]}, {1, 2})
        # Leaving out the earlier member is now a confirmed in-range deletion.
        r.rows.pop()
        await r.advance(refresh=True)
        self.assertEqual([row["generation"] for row in self.invalidated()], [1, 2])
        self.assertEqual({e["generation"] for e in self.detail(r.clock + timedelta(seconds=1))["confirmed"][0]["evidence"]}, {3})

    async def test_historical_insertion_and_same_count_replacement_revoke_proof(self):
        r = self.fixture()
        r.rows = [posting("old")]
        await r.advance()
        r.rows.insert(0, posting("late-record", 9))
        await r.advance(refresh=True)
        self.assertEqual([row["generation"] for row in self.invalidated()], [1])
        r.rows[0] = posting("replacement", 9)
        await r.advance(refresh=True)
        self.assertEqual([row["generation"] for row in self.invalidated()], [1, 2])

    async def test_incomplete_response_cannot_preserve_prior_proof(self):
        r = self.fixture()
        r.rows = [posting("original")]
        await r.advance()
        r.rows = [posting("one", 17), posting("two", 16), posting("three", 15), *r.rows]
        r.clock = START + timedelta(hours=18)
        with storage.connection() as db:
            db.execute("INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try) "
                       "VALUES(?,?,?,1,'{}',?)", (KEY, storage.stamp(START), storage.stamp(r.clock), storage.stamp(r.clock)))
        await r.advance(refresh=True)
        d = self.detail(r.clock + timedelta(seconds=1))
        self.assertEqual(d["confirmed"], [])
        self.assertEqual([row["generation"] for row in self.invalidated()], [1])
        self.assertEqual(r.state()[0]["complete"], 0)
        await r.advance()
        self.assertEqual(r.state()[1], r.exposed)
        self.assertEqual(len(self.detail(r.clock + timedelta(seconds=1))["confirmed"]), 1)

    async def test_date_only_cannot_establish_which_side_of_boundary_changed(self):
        r = self.fixture()
        r.rows = [posting("original")]
        await r.advance()
        ambiguous = dict(posting("date-only", 14), published_precision="date")
        r.rows.insert(0, ambiguous)
        await r.advance(refresh=True)
        self.assertEqual([row["generation"] for row in self.invalidated()], [1])

    async def test_fingerprint_change_cannot_use_predecessor_proof(self):
        r = self.fixture()
        r.rows = [posting("original")]
        await r.advance()
        other = dict(CHANNEL, code="another-query")
        d = self.detail(r.clock + timedelta(seconds=1))
        self.assertEqual(len(d["confirmed"]), 1)
        with storage.connection(read_only=True) as db:
            view = dated_scan.coverage_detail(db, KEY, other, DAY, r.clock + timedelta(seconds=1))
        self.assertEqual(view["confirmed"], [])

    async def test_disjoint_edits_in_verified_range_invalidate_whole_generation(self):
        r = self.fixture()
        r.rows = [posting("afternoon", 12), posting("morning", 7)]
        await r.advance()
        before = r.state()[0]["observed_at"]
        r.rows = [posting("late-amendment", 11), posting("retroactive", 6)]
        await r.advance(refresh=True)
        invalid = self.invalidated()
        self.assertEqual(len(invalid), 1)
        self.assertEqual(invalid[0]["upper_bound"][:19], before[:19])
        self.assertEqual(invalid[0]["lower_bound"][:19], START.isoformat()[:19])
