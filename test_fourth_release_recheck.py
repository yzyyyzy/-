import asyncio
import sqlite3
import subprocess
import sys
import unittest
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import coverage_audit as audit
import dated_scan
import storage
from test_p11_progress import CHANNEL, DAY, KEY, Replay, posting


class ReleaseRecheckTests(unittest.IsolatedAsyncioTestCase):
    async def setup_proof(self):
        r = Replay()
        folder = self.enterContext(TemporaryDirectory())
        self.enterContext(r.context(Path(folder) / "proof.sqlite"))
        r.setup()
        r.rows = [posting("original")]
        await r.advance()
        self.assertEqual(len(self.view(r)["confirmed"]), 1)
        return r

    def view(self, r):
        with storage.connection(read_only=True) as db:
            return dated_scan.coverage_detail(db, KEY, CHANNEL, DAY, r.clock + timedelta(milliseconds=1))

    async def test_revocation_commit_failure_leaves_old_proof_unavailable_until_retry(self):
        r = await self.setup_proof()
        r.rows = [posting("replacement")]
        original = audit.invalidate

        def fail_after_writes(*args, **kwargs):
            original(*args, **kwargs)
            raise sqlite3.OperationalError("simulated rollback before coverage transaction commits")

        with patch.object(audit, "invalidate", side_effect=fail_after_writes):
            with self.assertRaises(sqlite3.OperationalError):
                await r.advance(refresh=True)
        view = self.view(r)
        self.assertEqual(view["confirmed"], [])
        self.assertTrue(view["verification_pending"])
        self.assertEqual(view["invalidations"], [])
        self.assertIsNone(view["latest_effective_completion"])
        self.assertIsNotNone(view["latest_completion"])
        dated_scan.LOCKS.clear()
        await r.advance()
        view = self.view(r)
        self.assertEqual(view["verification_pending"], [])
        self.assertEqual(len(view["invalidations"]), 1)
        self.assertEqual(view["latest_effective_completion"]["generation"], 2)
        self.assertEqual(len(r.state()[1]), 2)
        await r.advance(refresh=True)
        self.assertEqual(len(r.state()[1]), 2)

    async def test_interrupted_refresh_never_exposes_proof_after_reopen(self):
        r = await self.setup_proof()
        r.rows = [posting("changed")]
        fetched, never = asyncio.Event(), asyncio.Event()

        async def interrupted(*args, **kwargs):
            result = await r.page(*args, **kwargs)
            fetched.set()
            await never.wait()
            return result

        with patch.object(dated_scan, "dated_procurement_page", side_effect=interrupted):
            task = asyncio.create_task(r.advance(refresh=True))
            await fetched.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        dated_scan.LOCKS.clear()
        self.assertEqual(self.view(r)["confirmed"], [])
        self.assertTrue(self.view(r)["verification_pending"])
        await r.advance()
        self.assertEqual([x["generation"] for x in self.view(r)["invalidations"]], [1])
        self.assertEqual(self.view(r)["verification_pending"], [])

    async def test_controlled_network_failure_preserves_historical_observation(self):
        r = await self.setup_proof()
        with patch.object(dated_scan, "dated_procurement_page", side_effect=TimeoutError("mock timeout")):
            await r.advance(refresh=True)
        self.assertEqual(len(self.view(r)["confirmed"]), 1)
        self.assertFalse(self.view(r)["verification_pending"])
        self.assertEqual(r.state()[0]["generation"], 1)


    async def test_process_exit_before_revocation_commit_is_fail_closed(self):
        r = await self.setup_proof()
        script = """
import asyncio, os, sys
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
import coverage_audit as audit
import dated_scan, storage
from test_p11_progress import Replay, posting
r = Replay()
r.rows = [posting("replacement")]
r.clock += timedelta(minutes=5)
original = audit.invalidate
def stop(*args, **kwargs):
    original(*args, **kwargs)
    os._exit(47)
with r.context(Path(sys.argv[1])), patch.object(audit, "invalidate", side_effect=stop):
    asyncio.run(r.advance(refresh=True))
"""
        proc = subprocess.run([sys.executable, "-B", "-X", "utf8", "-c", script, str(storage.DB)],
                              capture_output=True, timeout=20)
        self.assertEqual(proc.returncode, 47, proc.stderr.decode(errors="replace"))
        r.clock += timedelta(minutes=10)
        self.assertEqual(self.view(r)["confirmed"], [])
        self.assertTrue(self.view(r)["verification_pending"])
        self.assertFalse(self.view(r)["invalidations"])
        r.rows = [posting("replacement")]
        await r.advance()
        self.assertEqual(len(self.view(r)["invalidations"]), 1)
        self.assertEqual(self.view(r)["verification_pending"], [])
