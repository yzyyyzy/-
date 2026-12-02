import asyncio
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

from fastapi.testclient import TestClient
from playwright.async_api import async_playwright, expect

import dated_scan
import integrity
import monitor
import storage
import webapp

KEY = "zj-cg-notice"
FUJIAN = "fj-cg-notice"


class IntegrityTests(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(storage, "DB", folder / "state.sqlite3"))
        self.at = datetime(2026, 12, 2, 12, tzinfo=storage.TZ)
        self.enterContext(patch.object(webapp, "now", side_effect=lambda: self.at))
        self.entries = list(monitor.source_list())
        self.source, self.channel = next((s, c) for k, s, c in self.entries if k == KEY)
        self.day = self.at.date() - timedelta(days=1)
        self.start = dated_scan.day_start(self.day)
        self.hash = dated_scan.fingerprint(self.channel)
        storage.initialize()
        self.client = TestClient(webapp.app, base_url="http://localhost")
        self.addCleanup(self.client.close)

    def proof(self, db, generation, first, last):
        db.execute("INSERT INTO dated_list_coverage VALUES(?,?,?,?,?,?,1,?,'last_page')", (
            KEY, first.date().isoformat(), self.hash, generation, self.bound(first),
            self.bound(last - dated_scan.TICK), self.bound(self.at)))

    def bound(self, value):
        return dated_scan.format_bound(value)

    def job(self, db, key, first, end, *, repair=None):
        return db.execute("""INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
            VALUES(?,?,?,0,?,?)""", (key, self.bound(first), self.bound(end - dated_scan.TICK),
                                     json.dumps({"coverage_repair": repair}) if repair else "{}",
                                     self.bound(self.at))).lastrowid

    def get(self, suffix="", day=None):
        url = "/api/v1/integrity" + suffix
        response = self.client.get(url, params={"date": (day or self.day).isoformat()})
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def test_partial_job_and_checkpoint_leave_precise_uncovered_subranges(self):
        first = self.start
        middle = first + timedelta(hours=8)
        end = first + timedelta(days=1)
        with storage.connection() as db:
            self.proof(db, 1, first, middle)
            self.proof(db, 2, middle + timedelta(hours=4), end)
            job = self.job(db, KEY, middle, middle + timedelta(hours=3))
            db.execute("INSERT INTO dated_job_days VALUES(?,?,?,?,?,?)", (
                job, self.day.isoformat(), self.hash, 1, 3, self.bound(middle + timedelta(hours=1) - dated_scan.TICK)))
            self.job(db, KEY, middle, middle + timedelta(hours=4), repair="wrong")
        summary = self.get()
        detail = self.get("/" + KEY)
        row = next(x for x in summary["channels"] if x["id"] == KEY)
        self.assertEqual(sum(summary["coverage"].values()), len(self.entries))
        for field in ("coverage", "earliest_gap", "continuous_through", "task_count", "anomalies"):
            self.assertEqual(row[field], detail[field])
        self.assertEqual([x["state"] for x in detail["timeline"]], [
            "confirmed", "gap", "pending", "gap", "confirmed"])
        self.assertEqual(detail["continuous_through"], self.bound(middle))
        missing = [x for x in detail["anomalies"] if x["code"] == "gap_without_job"]
        self.assertEqual([x["impact"] for x in missing], [
            dated_scan.interval(middle, middle + timedelta(hours=1)),
            dated_scan.interval(middle + timedelta(hours=3), middle + timedelta(hours=4))])
        self.assertEqual(detail["jobs"][0]["confirmed_page"], 3)
        self.assertEqual(missing[1]["task_ids"], [job])

    def test_invalidations_repeat_recovery_and_current_day_grace(self):
        start = dated_scan.day_start(self.at.date())
        day = self.at.date().isoformat()
        with storage.connection() as db:
            self.proof(db, 1, start, self.at)
            db.execute("INSERT INTO dated_coverage_invalidations VALUES(?,?,?,?,?,?,?,?,NULL)", (
                KEY, day, self.hash, 1, self.bound(start), self.bound(self.at - dated_scan.TICK),
                self.bound(self.at), "mock mismatch"))
            for page in (1, 2):
                db.execute("""INSERT INTO dated_scan_attempts(channel,day,fingerprint,generation,started_at,ended_at,
                    result,checks,error) VALUES(?,?,?,?,?,?,'changed','[]',?)""", (
                    KEY, day, self.hash, page, self.bound(self.at), self.bound(self.at),
                    f"\u7b2c {page} \u9875\u5217\u8868\u951a\u70b9\u6216\u603b\u6570\u53d8\u5316"))
        detail = self.get("/" + KEY, self.at.date())
        self.assertTrue(detail["review_pending"])
        anomalies = {x["code"]: x for x in detail["anomalies"]}
        self.assertEqual(sum(x["code"] == "pagination_repeat" for x in detail["anomalies"]), 1)
        self.assertEqual(anomalies["gap_without_job"]["impact"]["end"], self.bound(self.at - timedelta(minutes=20)))
        with storage.connection() as db:
            self.proof(db, 3, start, self.at)
            db.execute("""INSERT INTO dated_list_scans(channel,day,fingerprint,generation,observed_at,confirmed_page,
                total,complete,last_read) VALUES(?,?,?,?,?,1,0,1,?)""",
                       (KEY, day, self.hash, 3, self.bound(self.at), self.bound(self.at)))
        detail = self.get("/" + KEY, self.at.date())
        self.assertEqual(detail["coverage"], "confirmed")
        self.assertEqual([x["state"] for x in detail["anomalies"] if x["code"] == "pagination_repeat"],
                         ["\u5df2\u6062\u590d"])

    def test_cadence_backoff_paused_blocked_and_independent_queues(self):
        source, channel = dict(self.source), dict(self.channel)
        saved = dict(last_list=self.bound(self.at - timedelta(minutes=22)))
        with storage.connection() as db:
            for supplement, expected in ((False, True), (True, False)):
                source["supplement"] = supplement
                item, _ = integrity.channel_view(db, (KEY, source, channel), saved, self.day,
                                                 self.at, "active", None, {}, {})
                self.assertEqual(any(x["code"] == "stale_list" for x in item["anomalies"]), expected)
            saved.update(error_type="temporary", next_at=self.bound(self.at + timedelta(hours=1)))
            source["supplement"] = False
            item, _ = integrity.channel_view(db, (KEY, source, channel), saved, self.day,
                                             self.at, "active", None, {}, {})
            self.assertEqual(item["run_state"], "backoff")
            channel["enabled"] = False
            item, _ = integrity.channel_view(db, (KEY, source, channel), saved, self.day,
                                             self.at, "active", None, {}, {})
            self.assertEqual(item["run_state"], "paused")
            self.assertFalse(any(x["code"] == "stale_list" for x in item["anomalies"]))
            old = self.bound(self.at - timedelta(days=2))
            for suffix, data, attempts in (("body", {}, 0), ("attachment", {"attachment_check": True, "fetched_at": old}, 2)):
                db.execute("""INSERT INTO detail_jobs(channel,url,data,priority,first_found,next_try,attempts)
                    VALUES(?,?,?,?,?,?,?)""", (KEY, "https://example.org/" + suffix, json.dumps(data), 2, old, old, attempts))
            db.execute("""INSERT INTO source_verifications(source,channel,detected_at,reminder_next_try)
                VALUES('fj-cg',?,?,?)""", (FUJIAN, old, old))
        data = self.get()
        self.assertEqual(data["queues"]["body"], {"pending": 1, "retry": 0})
        self.assertEqual(data["queues"]["attachment"]["retry"], 1)
        row = next(x for x in data["channels"] if x["id"] == KEY)
        self.assertTrue({"body_backlog", "attachment_backlog"} <= {x["code"] for x in row["anomalies"]})
        blocked = self.get("/" + FUJIAN)
        self.assertEqual(blocked["coverage"], "unknown")
        self.assertTrue(blocked["blocked"])
        self.assertEqual(blocked["blocked_intervals"][0]["end"], blocked["target"]["end"])
        with storage.connection() as db:
            db.execute("UPDATE source_verifications SET recovered_at=?", (self.bound(self.at),))
            monitor.write_state(db, FUJIAN, dict(error_type="captcha", next_at=self.bound(self.at + timedelta(hours=1))))
        recovered = self.get("/" + FUJIAN)
        self.assertFalse(recovered["blocked"])
        self.assertEqual(recovered["run_state"], "recovering")
        self.assertEqual(len(recovered["blocked_intervals"]), 1)

    def test_job_pagination_and_historical_proof_survive_blocking(self):
        end = self.start + timedelta(days=1)
        with storage.connection() as db:
            self.proof(db, 1, self.start, end)
            for n in range(22):
                self.job(db, KEY, self.start + timedelta(minutes=n), end)
            monitor.write_state(db, KEY, dict(error_type="certificate", error="mock certificate"))
        detail = self.get("/" + KEY)
        self.assertTrue(detail["blocked"])
        self.assertEqual(detail["coverage"], "confirmed")
        self.assertEqual(len(detail["blocked_intervals"]), 0)
        self.assertEqual(len(detail["jobs"]), 20)
        next_page = self.client.get("/api/v1/integrity/" + KEY, params={
            "date": self.day.isoformat(), "job_offset": detail["next_job"]}).json()
        self.assertEqual(len(next_page["jobs"]), 2)
        self.assertIsNone(next_page["next_job"])
        self.assertFalse({x["id"] for x in detail["jobs"]} & {x["id"] for x in next_page["jobs"]})
        with storage.connection(read_only=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 22)

    def test_existing_api_and_read_only_dashboard_flow_in_chromium(self):
        with storage.connection() as db:
            self.proof(db, 1, self.start, self.start + timedelta(days=1))
            published = self.bound(self.start + timedelta(hours=9))
            url = "https://example.org/terminal"
            stored = storage.encode(dict(published=published, fetched_at=self.bound(self.at)))
            db.execute("INSERT INTO projects(id,identity,data,subscribed,first_seen,updated) VALUES(1,'mock',?,0,?,?)",
                       (stored, published, published))
            db.execute("INSERT INTO notices(url,project_id,source,fingerprint,data,first_seen) VALUES(?,1,?,'mock',?,?)",
                       (url, self.source["id"], stored, published))
            db.execute("INSERT INTO dated_scan_rounds VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (
                KEY, self.day.isoformat(), self.hash, 1, published, self.bound(self.at), 1, 1,
                "complete", self.bound(self.at), None, 2))
            db.execute("INSERT INTO dated_scan_notices VALUES(?,?,?,?,?,?,?)",
                       (KEY, self.day.isoformat(), self.hash, 1, "terminal", published, url))
            db.execute("INSERT INTO dated_notice_processing VALUES(?,?,?,?,?,?,?,?,?)",
                       (KEY, url, published, url, self.bound(self.at), "[]", "failed", "[]", self.bound(self.at)))
            db.execute("""INSERT INTO source_verifications(source,channel,detected_at,reminder_next_try)
                VALUES('fj-cg',?,?,?)""", (FUJIAN, published, published))
        detail = self.get("/" + KEY)
        self.assertEqual(detail["attachment"]["terminal"], 1)
        self.assertEqual(detail["reconciliation"]["body"]["ingested"], 1)
        self.assertEqual(detail["reconciliation"]["attachments"]["failed"], 1)
        old = self.client.get(f"/api/v1/sources/{KEY}/coverage", params={"date": self.day.isoformat()})
        self.assertEqual(old.json()["reconciliation"], detail["reconciliation"])
        self.assertEqual(self.client.get("/api/v1/export.xlsx").status_code, 200)

        async def run():
            async with async_playwright() as playwright:
                browser = await playwright.chromium.launch()
                try:
                    page = await browser.new_page()
                    errors = []
                    page.on("pageerror", lambda error: errors.append(str(error)))

                    async def asgi_route(route):
                        request = route.request
                        response = self.client.request(request.method, request.url, content=request.post_data_buffer,
                                                       headers={"content-type": request.headers.get("content-type", "")})
                        await route.fulfill(status=response.status_code,
                                            headers={"content-type": response.headers.get("content-type", "text/plain")},
                                            body=response.content)

                    await page.route("**/*", asgi_route)
                    await page.goto("http://localhost/")
                    await expect(page.locator("#notice-table")).not_to_be_empty()
                    await page.locator('[data-tab="integrity"]').click()
                    await page.locator("#coverage-date").fill(self.day.isoformat())
                    await page.locator("#integrity-form button").click()
                    await expect(page.locator("#integrity-channels [data-channel-detail]")).to_have_count(len(self.entries))
                    await page.locator("#integrity-region").select_option(label=self.source["region"])
                    await page.locator("#integrity-source").select_option(self.source["id"])
                    await page.locator("#integrity-state").select_option("confirmed")
                    await expect(page.locator("#integrity-channels [data-channel-detail]")).to_have_count(1)
                    await page.locator('[data-channel-detail="' + KEY + '"]').click()
                    await expect(page.locator("#coverage-result .cover-confirmed")).to_have_count(1)
                    await expect(page.locator("#coverage-result .cover-confirmed")).to_be_visible()
                    await page.locator("#integrity-region").select_option("")
                    await page.locator("#integrity-source").select_option("")
                    await page.locator("#integrity-state").select_option("blocked")
                    await page.locator('#integrity-channels [data-open-verification]').click()
                    await expect(page.locator("#integrity-channels [data-open-verification]")).to_be_enabled()
                    await page.locator('[data-tab="sources"]').click()
                    await expect(page.locator("#source-table [data-open-verification]")).to_be_visible()
                    await page.locator('[data-tab="rule"]').click()
                    await page.locator("#preview").click()
                    await expect(page.locator("#preview-result")).not_to_be_empty()
                    self.assertEqual(errors, [])
                finally:
                    await browser.close()

        verification = AsyncMock()
        with (patch.dict(os.environ, {"PLAYWRIGHT_BROWSERS_PATH": str(storage.ROOT / ".browser")}),
              patch.object(webapp.app.state, "fujian", verification, create=True)):
            asyncio.run(run())
        verification.open_verification.assert_awaited_once()
        with storage.connection(read_only=True) as db:
            self.assertIsNone(db.execute("SELECT opened_at FROM source_verifications").fetchone()[0])
