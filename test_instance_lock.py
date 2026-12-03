import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from instance_lock import CollectionLockError, collection_instance


WORKER = r"""
import asyncio
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch
import storage
import monitor
import webapp
import uvicorn

path, entry, admitted, action, port = sys.argv[1:]
storage.DB = Path(path)

async def collect(*, force=False):
    Path(admitted).write_text('entered', encoding='utf-8')
    if action == 'hold':
        await asyncio.sleep(120)
    if action == 'fail':
        raise ValueError('injected startup failure')

@asynccontextmanager
async def runtime(app):
    await collect()
    yield

async def serve(self):
    async with webapp.app.router.lifespan_context(webapp.app):
        pass

def initialize():
    Path(admitted).write_text('initialized', encoding='utf-8')

with patch('migrate_channel_ids.initialize_runtime', initialize), patch.object(monitor, 'poll', collect), patch.object(webapp, 'collection_lifespan', runtime), patch.object(uvicorn.Server, 'serve', serve):
    if entry == 'direct':
        asyncio.run(serve(None))
    else:
        sys.argv = ['monitor', '--once'] if entry == 'once' else ['monitor', '--port', port]
        asyncio.run(monitor.main())
"""


class InstanceLockTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = self.folder / "test.sqlite3"
        with sqlite3.connect(self.database) as db:
            db.execute("CREATE TABLE witness (value INTEGER)")
            db.execute("INSERT INTO witness VALUES (7)")
        db.close()
        self.count = 0

    def worker(self, entry, action="done", path=None, port="19001"):
        self.count += 1
        admitted = self.folder / f"entered-{self.count}"
        process = subprocess.Popen([sys.executable, "-B", "-X", "utf8", "-c", WORKER,
                                    str(path or self.database), entry, str(admitted), action, port],
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
        self.addCleanup(self.stop, process)
        return process, admitted

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=10)

    def wait_until_started(self, process, witness):
        until = time.monotonic() + 15
        while not witness.exists() and process.poll() is None and time.monotonic() < until:
            time.sleep(0.05)
        self.assertTrue(witness.exists(), process.poll())

    def test_process_contention_all_writer_entry_paths_and_backup(self):
        for owner, rejected in (("server", ("server", "once", "direct")), ("once", ("once", "direct"))):
            with self.subTest(owner=owner):
                process, witness = self.worker(owner, "hold")
                self.wait_until_started(process, witness)
                try:
                    for entry in rejected:
                        other, second = self.worker(entry, port="19002")
                        _, error = other.communicate(timeout=15)
                        self.assertNotEqual(other.returncode, 0)
                        self.assertFalse(second.exists())
                        self.assertIn("已有采集或投递实例", error)
                    read = sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True)
                    copy = sqlite3.connect(":memory:")
                    try:
                        read.backup(copy)
                        self.assertEqual(copy.execute("SELECT value FROM witness").fetchone()[0], 7)
                    finally:
                        read.close()
                        copy.close()
                finally:
                    self.stop(process)
        next_owner, admitted = self.worker("direct")
        self.assertEqual(next_owner.communicate(timeout=15)[1], "")
        self.assertTrue(admitted.exists())
        self.assertTrue(self.database.with_name(self.database.name + ".collector.lock").exists())

    def test_startup_failure_releases_lock_and_permission_error_fails_closed(self):
        failed, witness = self.worker("direct", "fail")
        self.assertIn("injected startup failure", failed.communicate(timeout=15)[1])
        self.assertTrue(witness.exists())
        with collection_instance(self.database):
            pass
        unavailable = self.folder / "permission.sqlite3"
        unavailable.with_name(unavailable.name + ".collector.lock").mkdir()
        with self.assertRaisesRegex(CollectionLockError, "目录权限"):
            with collection_instance(unavailable):
                self.fail("lock failure allowed initialization")
        self.assertFalse(unavailable.exists())

    @unittest.skipUnless(os.name == "nt", "Windows path alias")
    def test_windows_case_and_junction_point_to_same_lock(self):
        alias = self.folder / "junction"
        subprocess.run(["cmd.exe", "/d", "/c", "mklink", "/J", str(alias), str(self.folder)],
                       capture_output=True, check=True)
        try:
            with collection_instance(self.database):
                for path in (self.database.with_name(self.database.name.upper()), alias / self.database.name):
                    with self.subTest(path=path), self.assertRaises(CollectionLockError):
                        with collection_instance(path):
                            self.fail("alias obtained the same lock")
        finally:
            alias.rmdir()

    def test_hard_link_alias_is_rejected(self):
        alias = self.folder / "alias.sqlite3"
        os.link(self.database, alias)
        with self.assertRaisesRegex(CollectionLockError, "硬链接"):
            with collection_instance(alias):
                self.fail("hard-linked database accepted")
