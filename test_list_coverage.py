import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from fastapi.testclient import TestClient
from playwright.sync_api import expect, sync_playwright

import dated_scan
import monitor
import storage
from webapp import app


DAY = "2026-11-27"
TODAY = "2026-12-02"
DATED = "zj-cg-notice"
ORDINARY = "zj-cg-correction"


def at(day, time):
    return f"{day}T{time}+08:00"


class ListCoverageTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(storage, "DB", Path(folder) / "coverage.db"))
        storage.initialize()
        channels = {key: (source, channel) for key, source, channel in monitor.source_list()}
        self.fingerprint = dated_scan.fingerprint(channels[DATED][1])
        self.calculated_at = datetime.fromisoformat(at(TODAY, "12:00:00.500"))
        self.enterContext(patch("webapp.now", return_value=self.calculated_at))
        # TestClient without its context manager does not start the collector lifespan.
        self.client = TestClient(app, base_url="http://127.0.0.1")
        self.addCleanup(self.client.close)

    def evidence(self, day, start, end, *, reason=dated_scan.LAST_PAGE, fingerprint=None, completed=None, key=DATED):
        with storage.connection() as db:
            db.execute("""INSERT INTO dated_list_coverage
                VALUES(?,?,?,coalesce((SELECT max(generation)+1 FROM dated_list_coverage),1),?,?,?,?,?)""",
                       (key, day, fingerprint or self.fingerprint, start, end,
                        1 if reason == dated_scan.EMPTY else 3, completed or at(TODAY, "11:00:00"), reason))

    def detail(self, key=DATED, day=DAY):
        response = self.client.get(f"/api/v1/sources/{key}/coverage", params={"date": day})
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def two_segments(self):
        self.evidence(DAY, at(DAY, "00:00:00.000"), at(DAY, "07:59:59.999"))
        self.evidence(DAY, at(DAY, "10:00:00.000"), at(DAY, "23:59:59.999"), reason=dated_scan.EMPTY)

    def test_gap_before_newer_coverage_and_pending_job(self):
        self.two_segments()
        monitor.state_save(DATED, dict(status="覆盖缺口", error="证书校验失败", last_list=at(TODAY, "11:02:00")))
        with storage.connection() as db:
            db.execute("""INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try,error)
                       VALUES(?,?,?,1,'{}',?,'网络连接失败')""",
                       (DATED, at(DAY, "08:00:00"), at(DAY, "11:59:59"), at(TODAY, "12:10:00")))
        data = self.detail()
        gap = {"start": at(DAY, "08:00:00.000"), "end": at(DAY, "10:00:00.000")}
        self.assertEqual(data["unconfirmed"], [gap])
        self.assertEqual(data["earliest_unconfirmed"], gap)
        self.assertEqual(data["continuous_through"], gap["start"])
        self.assertEqual(data["confirmed"][1]["evidence"][0]["reason"], "empty")
        self.assertEqual(data["latest_completion"]["end"], at("2026-11-28", "00:00:00.000"))
        self.assertEqual(data["last_list"], at(TODAY, "11:02:00"))
        self.assertEqual(data["error"], "证书校验失败")
        self.assertEqual(data["pending_jobs"][0]["error"], "网络连接失败")

    def test_merge_explicit_day_fingerprint_reasons_and_midnight(self):
        next_day = "2026-11-28"
        self.evidence(DAY, at("2026-11-26", "23:59:00.000"), at(DAY, "05:59:59.999"))
        self.evidence(DAY, at(DAY, "06:00:00.000"), at(DAY, "10:00:00.000"))
        self.evidence(DAY, at(DAY, "09:00:00.000"), at(DAY, "11:59:59.999"))
        self.evidence(DAY, at(DAY, "12:00:00.000"), at(DAY, "22:59:59.999"), fingerprint="old")
        self.evidence(DAY, at(DAY, "12:00:00.000"), at(DAY, "22:59:59.999"), reason="unknown")
        self.evidence(DAY, at(DAY, "12:00:00.000"), at(DAY, "22:59:59.999"), key="sh-cg-notice")
        self.evidence(DAY, at(DAY, "23:00:00.000"), at(next_day, "02:00:00.000"))
        data = self.detail()
        first, last = data["confirmed"]
        self.assertEqual(first["start"], at(DAY, "00:00:00.000"))
        self.assertEqual(first["end"], at(DAY, "12:00:00.000"))
        self.assertEqual(len(first["evidence"]), 3)
        self.assertEqual(last["end"], at(next_day, "00:00:00.000"))
        self.assertEqual(self.detail(day=next_day)["confirmed"], [])

    def test_today_observation_bound_and_calculation_cutoff(self):
        self.evidence(TODAY, at(TODAY, "00:00:00.000"), at(TODAY, "10:00:00.000"))
        self.evidence(TODAY, at(TODAY, "10:00:00.001"), at(TODAY, "12:00:01.000"),
                      completed=at(TODAY, "12:00:05"))
        data = self.detail(day=TODAY)
        self.assertEqual(data["target"]["end"], at(TODAY, "12:00:00.500"))
        self.assertEqual(data["unconfirmed"], [dict(start=at(TODAY, "10:00:00.001"),
                                                    end=data["calculated_at"])])
        self.evidence(TODAY, at(TODAY, "10:00:00.001"), data["calculated_at"],
                      completed=data["calculated_at"])
        clipped = self.detail(day=TODAY)
        self.assertEqual(clipped["continuous_through"], clipped["calculated_at"])
        self.assertEqual(clipped["unconfirmed"], [])

    def test_replacement_restores_only_its_observed_range(self):
        self.evidence(DAY, at(DAY, "00:00:00.000"), at(DAY, "23:59:59.999"))
        self.evidence(DAY, at(DAY, "00:00:00.000"), at(DAY, "11:59:59.999"))
        with storage.connection() as db:
            db.execute("""INSERT INTO dated_coverage_invalidations
                VALUES(?,?,?,1,?,?,?,'第 2 页变化',2)""", (
                DATED, DAY, self.fingerprint, at(DAY, "00:00:00.000"),
                at(DAY, "23:59:59.999"), at(TODAY, "11:00:00")))
        data = self.detail()
        self.assertEqual(data["continuous_through"], at(DAY, "12:00:00.000"))
        self.assertEqual(data["review_pending"], data["unconfirmed"])
        self.assertEqual(data["latest_completion"]["generation"], 1)
        self.assertEqual(data["latest_effective_completion"]["generation"], 2)

    def test_missing_evidence_ordinary_channel_pause_and_invalid_queries(self):
        missing = self.detail()
        self.assertEqual(missing["unconfirmed"], [missing["target"]])
        self.assertEqual(missing["continuous_through"], missing["target"]["start"])
        monitor.state_save(ORDINARY, dict(status="正常", last_list=at(TODAY, "10:05:00"),
                                          last_complete_scan=at(TODAY, "10:04:00")))
        ordinary = self.detail(ORDINARY)
        self.assertFalse(ordinary["evidence_supported"])
        self.assertEqual(ordinary["pending_jobs"], [])
        self.assertEqual(ordinary["last_list"], at(TODAY, "10:05:00"))
        self.assertIsNone(ordinary["continuous_through"])
        real_source_list = list(monitor.source_list())
        with patch("webapp.source_list", return_value=[
            (key, source, dict(channel, enabled=False) if key == ORDINARY else channel)
            for key, source, channel in real_source_list
        ]):
            self.assertFalse(self.detail(ORDINARY)["enabled"])
            self.assertEqual(self.detail(ORDINARY)["unconfirmed"], [])
        self.assertEqual(self.client.get("/api/v1/sources/unknown/coverage", params={"date": DAY}).status_code, 404)
        for day in ("2026-12-03", "invalid"):
            self.assertEqual(self.client.get(f"/api/v1/sources/{DATED}/coverage", params={"date": day}).status_code, 422)

    def test_browser_shows_gap_and_evidence_from_api(self):
        self.two_segments()
        monitor.state_save(ORDINARY, dict(status="正常", last_list=at(TODAY, "10:05:00")))

        def respond(route):
            url = urlsplit(route.request.url)
            if url.hostname != "127.0.0.1" or route.request.method != "GET":
                route.abort()
                return
            response = self.client.get(url.path + ("?" + url.query if url.query else ""))
            route.fulfill(status=response.status_code, body=response.content,
                          content_type=response.headers["content-type"])

        with patch.dict(os.environ, {"PLAYWRIGHT_BROWSERS_PATH": str(storage.ROOT / ".browser")}), sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            try:
                page = browser.new_page()
                page.clock.set_fixed_time(self.calculated_at)
                page.route("**/*", respond)
                page.goto("http://127.0.0.1/")
                page.get_by_role("button", name="采集完整性", exact=True).click()
                page.locator("#coverage-channel").select_option(DATED)
                page.locator("#coverage-date").fill(DAY)
                page.get_by_role("button", name="查询覆盖").click()
                result = page.locator("#coverage-result")
                expect(result).to_contain_text(f"连续覆盖上界 {DAY} 08:00:00.000")
                gap = result.get_by_role("row").filter(has_text="存在缺口")
                expect(gap).to_contain_text(f"{DAY} 08:00:00.000")
                expect(gap).to_contain_text(f"{DAY} 10:00:00.000")
                result.get_by_text("查看 1 条证据").first.click()
                expect(result.get_by_text("末页（第 3 页）", exact=False)).to_be_visible()
                expect(result.get_by_text("正文及附件对账未知。")).to_be_visible()
                with storage.connection() as db:
                    db.execute("""INSERT INTO dated_coverage_invalidations
                        VALUES(?,?,?,2,?,?,?,'第 2 页列表锚点变化',NULL)""",
                               (DATED, DAY, self.fingerprint, at(DAY, "10:00:00.000"),
                                at(DAY, "23:59:59.999"), at(TODAY, "11:01:00")))
                page.get_by_role("button", name="查询覆盖").click()
                expect(result.get_by_text("待复核", exact=True)).to_be_visible()
                result.get_by_text("历史失效证据", exact=True).click()
                expect(result.get_by_text("第 2 页列表锚点变化", exact=False)).to_be_visible()
                page.locator("#coverage-channel").select_option(ORDINARY)
                page.get_by_role("button", name="查询覆盖").click()
                expect(result.get_by_text("证据不足", exact=True)).to_be_visible()
                expect(result).to_contain_text("没有尚未完成的重叠任务")
            finally:
                browser.close()
