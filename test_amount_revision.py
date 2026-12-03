import json
import sqlite3
import unittest
from contextlib import contextmanager
from unittest.mock import patch

import storage


class AmountRevisionTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)

        @contextmanager
        def use_database(*args, **kwargs):
            with self.db:
                yield self.db

        with patch.object(storage, "connection", use_database):
            storage.initialize()
        self.notice = dict(url="https://example.invalid/1", title="浙江消防采购", buyer="采购单位",
                           number="A9", package="", kind="招标", region="浙江",
                           published="2026-12-03T11:00:00+08:00", published_precision="time",
                           status="正常采购", content="", budget=100, ceiling=120,
                           evidence={"budget": {"raw": "预算100元", "status": "已提取"}})
        self.project_id = self.ingest(self.notice)

    def ingest(self, item, silent=False):
        return storage.ingest(self.db, item, "mock", silent=silent, destinations=("飞书",))

    def project(self):
        return json.loads(self.db.execute("SELECT data FROM projects WHERE id=?", (self.project_id,)).fetchone()[0])

    def count(self, table):
        return self.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    def test_same_day_date_only_does_not_replace_known_amount(self):
        incoming = dict(self.notice, budget=99, published="2026-12-03T00:00:00+08:00",
                        published_precision="date", fetched_at="2026-12-04T00:00:00+08:00",
                        evidence={"budget": {"raw": "预算99元", "status": "已提取"}})
        self.ingest(incoming)
        current = self.project()
        self.assertEqual(current["budget"], 100)
        self.assertEqual(current["published"], self.notice["published"])
        self.assertEqual(current["evidence"]["budget"]["raw"], "预算100元")
        pending = current["evidence"]["budget"]["pending_revision"]
        self.assertEqual((pending["value"], pending["evidence"]["raw"]), (99, "预算99元"))
        self.ingest(incoming)
        self.assertEqual(self.count("versions"), 2)
        self.assertEqual(self.count("events"), 1)

    def test_same_exact_release_with_changed_body_stays_reviewable(self):
        first = self.project()
        self.ingest(dict(self.notice, budget=99, fetched_at="2026-12-04T00:00:00+08:00"))
        self.assertEqual(self.project()["budget"], first["budget"])
        self.assertEqual(self.project()["evidence"]["budget"]["pending_revision"]["value"], 99)
        self.ingest(self.notice)
        self.assertEqual(self.project()["evidence"]["budget"]["pending_revision"]["value"], 99)
        self.assertEqual(self.count("events"), 1)

    def test_verified_new_release_and_reliable_correction_still_update(self):
        recent = dict(self.notice, budget=99, published="2026-12-03T13:00:00+08:00")
        self.ingest(recent)
        self.ingest(dict(self.notice, budget=98))  # older precise publication
        self.assertEqual(self.project()["budget"], 99)
        changed = dict(self.notice, url="https://example.invalid/correction", kind="更正",
                       related=[self.notice["url"]], budget=105, published="2026-12-03T00:00:00+08:00",
                       published_precision="date")
        self.assertEqual(self.ingest(changed), self.project_id)
        self.assertEqual(self.project()["budget"], 105)
        self.assertEqual(self.count("events"), 3)

    def test_uncertain_scope_can_fill_missing_fields_and_packages(self):
        self.ingest(dict(self.notice, package_budgets=[dict(package="1", amount=40)]))
        incoming = dict(self.notice, budget=98, package_budgets=[dict(package="1", amount=50, ceiling=60),
                                                                  dict(package="2", amount=15)])
        self.ingest(incoming, silent=True)
        current = self.project()
        self.assertEqual(current["budget"], 100)
        self.assertEqual(current["package_budgets"], [dict(package="1", amount=40, ceiling=60),
                                                      dict(package="2", amount=15)])
        self.assertEqual(self.count("events"), 1)

    def test_newer_confirmation_clears_pending_for_same_authoritative_amount(self):
        self.ingest(dict(self.notice, budget=99))
        self.ingest(dict(self.notice, published="2026-12-03T14:00:00+08:00"))
        self.assertEqual(self.project()["budget"], 100)
        self.assertNotIn("pending_revision", self.project()["evidence"]["budget"])
        self.assertEqual(self.count("events"), 1)

    def test_later_confirmed_release_can_have_same_hash_as_pending_amount(self):
        changed = dict(self.notice, budget=99)
        self.ingest(changed)
        self.ingest(dict(changed, published="2026-12-03T14:00:00+08:00"))
        self.assertEqual(self.project()["budget"], 99)
        self.assertNotIn("pending_revision", self.project()["evidence"]["budget"])
        self.assertEqual(self.count("events"), 2)
