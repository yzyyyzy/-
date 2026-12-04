import asyncio
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from unittest.mock import AsyncMock, patch

import monitor
import storage
from test_monitor import notice


class NoticeIdempotencyTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(storage, "DB", Path(folder) / "notices.sqlite3"))
        storage.initialize()
        self.first = notice("one")
        self.channel = "test:notice"
        self.source = {"id": "official", "region": "浙江"}

    def rule(self, **criteria):
        with storage.connection() as db:
            db.execute("UPDATE rules SET data=?", (storage.encode(dict(storage.DEFAULT, **criteria)),))

    def put(self, row, source="official", **options):
        with storage.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            return storage.ingest(db, dict(row), source, destinations=("飞书",), **options)

    def events(self):
        with storage.connection(read_only=True) as db:
            rows = [(r["id"], r["project_id"], r["kind"], json.loads(r["data"]).get("source_url"))
                    for r in db.execute("SELECT * FROM events ORDER BY id")]
            self.assertEqual([tuple(r) for r in db.execute("SELECT event_id,channel FROM deliveries ORDER BY event_id")],
                             [(row[0], "飞书") for row in rows])
        return rows

    def new_urls(self):
        return [row[3] for row in self.events() if row[2] == "新标讯"]

    def queue(self, item):
        with storage.connection() as db:
            monitor.enqueue(db, self.channel, [item], storage.stamp(), 0)
            return db.execute("SELECT * FROM detail_jobs WHERE channel=? AND url=?",
                              (self.channel, item["url"])).fetchone()

    def detail(self, item, job):
        with (patch.object(monitor, "targets", return_value={"飞书": "mock-only"}),
              patch.object(monitor, "fetch_detail_work", AsyncMock(return_value=dict(item)))):
            asyncio.run(monitor.process_detail(None, job, self.source, {}, {}))

    def test_a_repeat_and_match_churn(self):
        self.rule(content="有效标记")
        row = dict(self.first, content="有效标记")
        for candidate in (row, row, dict(row, content="普通内容"), row, row):
            self.put(candidate, first_intent="live")
        self.assertEqual(self.new_urls(), [row["url"]])

    def test_b_attachment_late_match_on_a_second_notice(self):
        self.rule(minimum=50000, unknown_budget=False)
        project = self.put(self.first)
        candidate = notice("attachment", budget=None, attachments=["https://example.org/file.pdf"])
        self.detail(candidate, self.queue(candidate))
        self.assertEqual(self.new_urls(), [self.first["url"]])
        with storage.connection(read_only=True) as db:
            task = db.execute("SELECT * FROM detail_jobs WHERE url=?", (candidate["url"],)).fetchone()

        async def read_pdf(_fetcher, item, **_):
            item["budget"] = 80000
            return []

        with (patch.object(monitor, "targets", return_value={"飞书": "mock-only"}),
              patch.object(monitor, "check_attachments", read_pdf)):
            asyncio.run(monitor.process_detail(None, task, self.source, {}, {}))
            asyncio.run(monitor.process_detail(None, task, self.source, {}, {}))
        self.assertEqual(self.new_urls(), [self.first["url"], candidate["url"]])
        self.assertEqual({row[1] for row in self.events()}, {project})

    def test_c_revised_body_keeps_project_change(self):
        self.put(self.first)
        revised = dict(self.first, budget=self.first["budget"] + 500,
                       published="2026-12-05T10:30:00+08:00")
        self.put(revised)
        self.put(revised)
        self.assertEqual([row[2] for row in self.events()], ["新标讯", "项目变更"])

    def test_d_independent_matching_notices_in_same_project(self):
        self.rule(content="有效标记")
        first = dict(self.first, content="普通项目内容")
        second = notice("second", content="有效标记")
        third = notice("third", content="另一条有效标记")
        project = self.put(first)
        self.assertEqual(self.put(second), project)
        self.assertEqual(self.put(third), project)
        self.assertEqual(self.new_urls(), [second["url"], third["url"]])

    def test_e_cross_source_identity_and_known_shanghai_alias(self):
        first = dict(self.first, url="https://ljsca.shggzy.com/jyxxzcgg/123?cExt=a")
        self.put(first, "sh-gg")
        self.put(first, "other")
        mirror = dict(first, url="https://ljsca.shggzy.com/jyxxzcgg/123?cExt=b")
        self.put(mirror, "sh-gg")
        independent = dict(first, url="https://elsewhere.example.org/jyxxzcgg/123?cExt=a")
        self.put(independent, "other")
        self.assertEqual(self.new_urls(), [first["url"], independent["url"]])
        # An older snapshot predating the key still identifies the official Shanghai path.
        with storage.connection() as db:
            db.execute("UPDATE events SET event_key=NULL")
        self.put(dict(first, url="https://ljsca.shggzy.com/jyxxzcgg/123?cExt=c"), "sh-gg")
        self.assertEqual(self.new_urls(), [first["url"], independent["url"]])

    def test_f_stage_transition_remains_distinct(self):
        intent = dict(self.first, kind="采购意向", package="")
        p = self.put(intent, silent=True)
        formal = notice("formal", package="", related=[intent["url"]],
                        published="2026-12-05T09:00:00+08:00")
        self.assertEqual(self.put(formal), p)
        self.put(formal, enrichment=True)
        mirror = dict(formal, url=notice("separate-formal")["url"], related=[])
        self.assertEqual(self.put(mirror, "another-source"), p)
        self.assertEqual([(row[2], row[3]) for row in self.events()],
                         [("采购阶段更新", formal["url"]), ("新标讯", mirror["url"])])

    def parallel(self, rows):
        gate = Barrier(len(rows))

        def handle(row):
            gate.wait(timeout=10)
            return self.put(row, first_intent="live")

        with ThreadPoolExecutor(max_workers=len(rows)) as pool:
            return list(pool.map(handle, rows))

    def test_g_concurrent_same_notice(self):
        ids = self.parallel([self.first, self.first])
        self.assertEqual(len(set(ids)), 1)
        self.assertEqual(self.new_urls(), [self.first["url"]])

    def test_h_concurrent_different_notices(self):
        two = notice("two")
        ids = self.parallel([self.first, two])
        self.assertEqual(len(set(ids)), 1)
        self.assertCountEqual(self.new_urls(), [self.first["url"], two["url"]])

    def test_i_atomic_write_failures(self):
        self.put(self.first)
        novel = notice("novel")
        tables = ("projects", "notices", "versions", "events", "deliveries")

        def snapshot(db):
            return {table: [tuple(r) for r in db.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                    for table in tables}

        with storage.connection(read_only=True) as db:
            before = snapshot(db)
        for table in ("notices", "events", "deliveries"):
            with self.subTest(table=table), self.assertRaisesRegex(sqlite3.IntegrityError, "forced"):
                with storage.connection() as db:
                    db.execute("BEGIN IMMEDIATE")
                    db.execute(f"CREATE TEMP TRIGGER abort_write BEFORE INSERT ON {table} "
                               "BEGIN SELECT RAISE(ABORT, 'forced'); END")
                    storage.ingest(db, dict(novel), "official", destinations=("飞书",))
            with storage.connection(read_only=True) as db:
                self.assertEqual(snapshot(db), before)
        self.put(novel)
        self.put(novel)
        self.assertEqual(self.new_urls(), [self.first["url"], novel["url"]])

    def test_j_failed_delivery_reuses_id(self):
        self.put(self.first)
        event_id = self.events()[0][0]
        send = AsyncMock(side_effect=[ValueError("mock failure"), None])
        with (patch.object(monitor, "targets", return_value={"飞书": "mock-only"}),
              patch.object(monitor, "send_feishu", send), patch.object(monitor, "reminders"),
              patch.object(monitor.httpx, "AsyncClient")):
            asyncio.run(monitor.send_due({}))
            with storage.connection() as db:
                failed = db.execute("SELECT event_id,attempts,sent,error FROM deliveries").fetchone()
                self.assertEqual(tuple(failed), (event_id, 1, None, "mock failure"))
                db.execute("UPDATE deliveries SET next_try='2000-01-01T00:00:00+08:00'")
            self.put(self.first, enrichment=True)
            asyncio.run(monitor.send_due({}))
        self.assertEqual(send.await_count, 2)
        with storage.connection(read_only=True) as db:
            receipt = db.execute("SELECT event_id,attempts,sent,error FROM deliveries").fetchone()
            self.assertEqual((receipt[0], receipt[1], receipt[3]), (event_id, 2, None))
            self.assertTrue(receipt[2])
        self.assertEqual(self.new_urls(), [self.first["url"]])

    def test_k_legacy_trigger_known_and_ambiguous(self):
        self.rule(content="有效标记")
        row = dict(self.first, content="有效标记")
        p = self.put(row)
        fresh = notice("fresh", content="有效标记")
        with storage.connection() as db:
            db.execute("UPDATE events SET event_key=NULL")
            stamp = storage.stamp()
            legacy = db.execute("INSERT INTO events(project_id,kind,data,time) VALUES(?,?,?,?)",
                                (p, "新标讯", storage.encode({"url": fresh["url"]}), stamp)).lastrowid
            db.execute("INSERT INTO deliveries(event_id,channel,next_try,sent) VALUES(?,'飞书',?,?)",
                       (legacy, stamp, stamp))
            db.execute("UPDATE deliveries SET sent=coalesce(sent,?)", (stamp,))
            original = [tuple(r) for r in db.execute("SELECT * FROM deliveries ORDER BY event_id")]
        self.put(dict(row, content="普通内容"))
        self.put(row)
        self.put(fresh)
        self.assertEqual(self.new_urls(), [row["url"], None, fresh["url"]])
        with storage.connection(read_only=True) as db:
            self.assertEqual([tuple(r) for r in db.execute("SELECT * FROM deliveries ORDER BY event_id")][:2],
                             original)

    def test_l_detail_process_exit_leaves_one_notice(self):
        job = self.queue(self.first)
        code = """
import asyncio, os, sys
from pathlib import Path
from unittest.mock import patch
import monitor, storage
storage.DB = Path(sys.argv[1])
async def crash(*args):
    os._exit(23)
with storage.connection(read_only=True) as db:
    job = db.execute('SELECT * FROM detail_jobs').fetchone()
with patch.object(monitor, 'fetch_detail_work', crash):
    asyncio.run(monitor.process_detail(None, job, {'id':'official'}, {}, {}))
"""
        result = subprocess.run([sys.executable, "-B", "-c", code, str(storage.DB)], check=False)
        self.assertEqual(result.returncode, 23)
        with storage.connection(read_only=True) as db:
            persisted = db.execute("SELECT * FROM detail_jobs").fetchone()
            self.assertEqual(tuple(persisted), tuple(job))
        self.detail(self.first, persisted)
        self.detail(self.first, persisted)
        self.assertEqual(self.new_urls(), [self.first["url"]])

    def test_m_concurrent_event_insert_is_independent_of_project(self):
        first = self.put(self.first, silent=True)
        second = self.put(notice("another-project", number="OTHER"), silent=True)
        self.assertNotEqual(first, second)
        gate = Barrier(2)

        def write(project):
            gate.wait(timeout=10)
            with storage.connection() as db:
                storage.emit(db, project, "新标讯", {"source_url": self.first["url"]}, ("飞书",))

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(write, (first, second)))
        self.assertEqual(self.new_urls(), [self.first["url"]])

    def test_n_body_revision_can_first_match_and_change_project_together(self):
        self.rule(minimum=50000, unknown_budget=False)
        p = self.put(self.first)
        other = notice("late-revision", budget=30000, published="2026-12-03T11:30:00+08:00")
        self.assertEqual(self.put(other, first_intent="live"), p)
        self.assertEqual(self.new_urls(), [self.first["url"]])
        revised = dict(other, budget=90000)
        self.assertEqual(self.put(revised, first_intent="live"), p)
        expected = [("新标讯", self.first["url"]), ("项目变更", other["url"]), ("新标讯", other["url"])]
        self.assertEqual([(r[2], r[3]) for r in self.events()], expected)
        self.put(revised)
        self.assertEqual([(r[2], r[3]) for r in self.events()], expected)

    def test_o_query_normalization_does_not_alias_other_notices(self):
        links = (
            "https://elsewhere.example.org/jyxxzcgg/123?cExt=a",
            "https://elsewhere.example.org/jyxxzcgg/123?cExt=b",
            "https://ljsca.shggzy.com/jyxxzcgg/123?cExt=a",
            "https://ljsca.shggzy.com/jyxxzcgg/123?cExt=b",
            "https://ljsca.shggzy.com/jyxxzcgg/1234?cExt=b",
            "https://ljsca.shggzy.com/other/123?cExt=a",
            "https://ljsca.shggzy.com/other/123?cExt=b",
        )
        projects = {self.put(dict(self.first, url=link)) for link in links}
        self.assertEqual(len(projects), 1)
        self.assertEqual(self.new_urls(), [link for i, link in enumerate(links) if i != 3])
        with storage.connection(read_only=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM notices").fetchone()[0], len(links))
