import io
import json
import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
from fastapi.testclient import TestClient
from openpyxl import load_workbook

import storage
import dated_scan
import fujian_session
from feishu_messages import MAX_PAYLOAD_BYTES, display_amount, feishu_lines, fit_feishu_lines
import monitor
from collector import FujianDetailUnavailable, detail, extract, fujian_detail, list_rows, lost_overlap, read_sources, recover_fujian_detail, scan_list, shanghai_notice_path
from monitor import fujian_channels, source_list, backfill_step, capture, choose_backfill, enqueue, process_detail, ready_details, send_verification_reminder, settings, state_save, states
from notice_fields import parse_fields
from storage import TZ, connection, ingest, initialize, now, reminders, stamp
from webapp import app


def notice(path, **updates):
    return dict(dict(url="https://example.org/detail/" + path, title="消防应急装备采购招标公告",
                     buyer="某消防救援站", number="PRJ-2026-1", package="1", kind="招标",
                     region="浙江", content="采购消防应急装备", budget=100000, status="",
                     published="2026-11-28T09:00:00+08:00", deadline="2026-12-04T09:00:00+08:00"), **updates)


class FlowTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        db = patch.object(storage, "DB", Path(self.folder.name) / "test.db")
        db.start()
        self.addCleanup(db.stop)
        initialize()

    def test_fujian_challenge_preserves_checkpoint_and_prioritizes_latest_on_recovery(self):
        source = next(source for source in read_sources() if source["id"] == "fj-cg")
        key, channel = "fj-cg-notice", source["channels"][0]
        session = fujian_session.FujianSession({key: channel})
        visible = dict(captcha=True, loading=False, menu="采购公告", rows=[["/old", "旧公告"]], empty=False, page=1)

        class Page:
            url = channel["url"]
            brought_forward = 0

            def is_closed(self):
                return False

            async def evaluate(self, *_):
                return visible

            async def bring_to_front(self):
                self.brought_forward += 1


        session.page = Page()
        fetcher = type("Fetcher", (), {"fujian_session": session})()
        started = now() - timedelta(days=1)
        checkpoint = dict(confirmed_page=2, page=3, anchors=["原页面锚点"], recognized=True)
        with connection() as db:
            db.execute("""INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
                VALUES(?,?,?,?,?,?)""", (key, stamp(started), stamp(), 1, storage.encode(checkpoint), stamp()))
            job = db.execute("SELECT * FROM backfill_jobs").fetchone()

        async def run():
            with patch("monitor.scan_list", side_effect=fujian_session.FujianCaptchaRequired):
                await backfill_step(fetcher, job, channel)
            with connection() as db:
                incident = fujian_session.active_verification(db)
                updated = db.execute("SELECT cursor,silent FROM backfill_jobs").fetchone()
                self.assertEqual(json.loads(updated["cursor"])["anchors"], checkpoint["anchors"])
                self.assertEqual(updated["silent"], 1)
                self.assertEqual(fujian_session.record_challenge(db, "fj-cg-correction"), incident["id"])
            await session.open_verification(incident["id"])
            await session.open_verification(incident["id"])
            self.assertEqual(session.page.brought_forward, 2)
            await session.observe()
            visible.update(captcha=False, menu="全部", empty=False)
            with patch.object(session, "select_menu", new_callable=AsyncMock) as switch_menu:
                await session.observe()
                switch_menu.assert_not_awaited()
            with connection() as db:
                self.assertIsNotNone(fujian_session.active_verification(db))
            visible.update(menu="采购公告", rows=[], empty=False)
            await session.observe()
            with connection() as db:
                self.assertIsNotNone(fujian_session.active_verification(db))
            visible.update(empty=True, fresh=True)
            await session.observe()
            with patch.object(session, "wait_view", new_callable=AsyncMock) as wait_view:
                same_page, verified = await session.prepare(key, channel, refresh=True)
                self.assertIs(same_page, session.page)
                self.assertEqual(verified, visible)
                wait_view.assert_not_awaited()
            with connection() as db:
                self.assertIsNone(fujian_session.active_verification(db))
                self.assertEqual(fujian_session.pending_latest(db)["channel"], key)
                self.assertIsNone(db.execute("SELECT verification_id FROM source_verification_confirmations").fetchone())
                self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 1)
                self.assertIsNotNone(db.execute("SELECT reminder_cancelled_at FROM source_verifications").fetchone()[0])
                db.execute("UPDATE source_verifications SET reminder_sent_at=? WHERE id=?", (stamp(), incident["id"]))
                self.assertEqual(fujian_session.record_challenge(db, key), incident["id"])
                self.assertIsNotNone(fujian_session.active_verification(db)["reminder_sent_at"])
            await session.observe()
            with self.assertRaises(fujian_session.VerificationChanged):
                await session.open_verification(incident["id"])
            self.assertEqual(next(row for row in states() if row["id"] == key)["verification"]["state"], "已恢复采集")

            async def empty_scan(*_, cursor, on_page, **__):
                cursor.update(recognized=True, confirmed_page=0)
                on_page([])
                return [], False

            with patch("monitor.scan_list", side_effect=empty_scan):
                await capture(fetcher, key, source, channel, dict(baseline=stamp(started), history_initialized=True), {})
            with connection() as db:
                self.assertIsNone(fujian_session.pending_latest(db))
                self.assertEqual(db.execute("SELECT silent FROM backfill_jobs").fetchone()[0], 1)
                self.assertGreater(fujian_session.record_challenge(db, key), incident["id"])

        asyncio.run(run())

    def test_fujian_confirmed_reminder_retries(self):
        key = "fj-cg-notice"
        with connection() as db:
            first_id = fujian_session.record_challenge(db, key)
        config = {"FEISHU_SECRET": "fixture-secret"}
        destinations = {"飞书": "https://example.test/feishu", "Webhook": "https://example.test/other"}
        session = fujian_session.FujianSession(fujian_channels())
        requests = []
        session.block_observation = (first_id, session.page, 0, True)

        def respond(request):
            self.assertEqual(str(request.url), destinations["飞书"])
            requests.append(json.loads(request.content))
            return httpx.Response(503 if len(requests) == 1 else 200, json={"code": 0})

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                await send_verification_reminder(client, config, destinations, session)
                await send_verification_reminder(client, config, destinations, session)
                self.assertEqual(len(requests), 1)
                with connection() as db:
                    self.assertEqual(fujian_session.active_verification(db)["reminder_error"], "HTTP 503")
                    db.execute("UPDATE source_verifications SET reminder_next_try=? WHERE id=?", (stamp(), first_id))
                await send_verification_reminder(client, config, destinations, session)
                await send_verification_reminder(client, config, destinations, session)

        asyncio.run(run())
        self.assertEqual(len(requests), 2)
        self.assertIn("【需人工验证】\n福建省政府采购网\n\n触发栏目：采购公告", requests[1]["content"]["text"])
        self.assertEqual(requests[1]["content"]["text"].splitlines()[-3:], [
            "1. 打开本机后台 http://127.0.0.1:8765/",
            "2. 在「采集状态」找到对应栏目，点击「打开验证窗口」",
            "3. 在官网「采购公告」栏目输入验证码，点击「查询」",
        ])
        self.assertNotIn(config["FEISHU_SECRET"], json.dumps(requests[1]))
        with connection() as db:
            self.assertEqual(fujian_session.active_verification(db)["reminder_attempts"], 2)
            self.assertIsNotNone(fujian_session.active_verification(db)["reminder_sent_at"])
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM deliveries").fetchone()[0], 0)

    def test_fujian_reminder_names_the_triggering_menu(self):
        async def run():
            session = fujian_session.FujianSession(fujian_channels())
            with patch("monitor.send_feishu", new_callable=AsyncMock) as sender:
                for key, channel in session.channels.items():
                    menu = channel["actions"][0]["text"]
                    with connection() as db:
                        db.execute("UPDATE source_verifications SET recovered_at=?,latest_checked_at=?", (stamp(), stamp()))
                        incident = fujian_session.record_challenge(db, key)
                    session.block_observation = (incident, session.page, 0, True)
                    await send_verification_reminder(None, {}, {"飞书": "https://example.test/"}, session)
                    lines = sender.await_args.args[-1]
                    self.assertEqual(lines[0], "【需人工验证】")
                    self.assertEqual([line for line in lines if line.startswith("触发栏目：")],
                                     [f"触发栏目：{menu}"])

        asyncio.run(run())

    def test_fujian_notice_requires_six_seconds_of_observed_blocking(self):
        channel = fujian_channels()["fj-cg-notice"]
        session = fujian_session.FujianSession({channel["id"]: channel})
        state = dict(captcha=True, loading=False, menu="采购公告", rows=[], empty=False, page=1)

        class Page:
            url = channel["url"]

            def is_closed(self):
                return False

            async def evaluate(self, *_):
                return state

        session.page = Page()
        with connection() as db:
            incident = fujian_session.record_challenge(db, channel["id"])

        async def run():
            with patch("fujian_session.monotonic") as clock, patch(
                    "monitor.send_feishu", new_callable=AsyncMock) as send:
                targets = {"飞书": "https://example.test"}
                for seconds in (0, 2, 5):
                    clock.return_value = seconds
                    await session.observe()
                    await send_verification_reminder(None, {}, targets, session)
                send.assert_not_awaited()
                clock.return_value = 6
                await session.observe()
                await send_verification_reminder(None, {}, targets, session)
                await send_verification_reminder(None, {}, targets, session)
                send.assert_awaited_once()
                self.assertTrue(session.can_remind(incident))
                state.update(captcha=False, rows=[["新结果"]], fresh=True)
                await session.observe()
                self.assertFalse(session.can_remind(incident))
                with connection() as db:
                    self.assertIsNone(session.active(db))
                    self.assertEqual(db.execute("SELECT count(*) FROM source_verification_confirmations").fetchone()[0], 0)

        asyncio.run(run())

    def test_fujian_reminder_recovers_from_closed_browser_without_dashboard(self):
        from playwright.async_api import Error as PlaywrightError

        channel = fujian_channels()["fj-cg-notice"]
        key = channel["id"]
        session = fujian_session.FujianSession({key: channel})
        state = dict(captcha=True, loading=False, menu="采购公告", rows=[], empty=False)

        class Page:
            url = channel["url"]

            def is_closed(self):
                return False

            async def evaluate(self, *_):
                return state

        previous = session.page = Page()
        with connection() as db:
            verification_id = fujian_session.record_challenge(db, key)
        session.position_probe = (verification_id, 0)
        session.page_closed(previous)
        replacement = Page()

        async def reopen():
            if session.page is None and clock.return_value == 0:
                raise PlaywrightError("browser closed during launch")
            session.page = replacement
            return replacement

        async def run():
            with patch.object(session, "position_verification", new_callable=AsyncMock), patch.object(
                    session, "browser_page", side_effect=reopen) as open_page, patch(
                    "monitor.send_feishu", new_callable=AsyncMock) as send:
                destinations = {"飞书": "https://example.test"}
                for tick in (0, 4, 10, 16):
                    clock.return_value = tick
                    await session.observe()
                self.assertEqual(open_page.await_count, 2)
                self.assertTrue(session.can_remind(verification_id))
                session.page_closed(replacement)
                await send_verification_reminder(None, {}, destinations, session)
                await send_verification_reminder(None, {}, destinations, session)
                send.assert_awaited_once()
                with connection() as db:
                    row = session.active(db)
                    self.assertIsNone(row["opened_at"])
                    self.assertIsNotNone(row["reminder_sent_at"])

        with patch("fujian_session.monotonic") as clock:
            asyncio.run(run())

    def test_fujian_new_window_after_recovery_gets_its_own_reminder_id(self):
        key = "fj-cg-notice"
        session = fujian_session.FujianSession(fujian_channels())
        with connection() as db:
            first = fujian_session.record_challenge(db, key)
            db.execute("UPDATE source_verifications SET recovered_at=?,reminder_sent_at=? WHERE id=?",
                       (stamp(), stamp(), first))
            session.challenged(db, key)
            newer = session.active(db)
            self.assertGreater(newer["id"], first)
            self.assertIsNone(newer["reminder_sent_at"])
            history = db.execute("SELECT recovered_at,reminder_sent_at FROM source_verifications WHERE id=?",
                                 (first,)).fetchone()
            self.assertTrue(all(history))

    def test_fujian_startup_checks_before_its_persisted_next_at(self):
        from monitor import schedule

        key = "fj-cg-notice"
        source, channel = next((s, c) for cid, s, c in source_list() if cid == key)
        session = fujian_session.FujianSession({key: channel})
        state_save(key, {"next_at": stamp(now() + timedelta(hours=1))})

        async def run():
            checked = asyncio.Event()

            async def capture_probe(*args):
                checked.set()

            with patch("monitor.enabled_channels", return_value={key: (source, channel)}), patch(
                    "monitor.capture", side_effect=capture_probe) as scan:
                task = asyncio.create_task(schedule(session))
                try:
                    await asyncio.wait_for(checked.wait(), timeout=2)
                    self.assertEqual(scan.await_args.args[1], key)
                    self.assertFalse(session.scan_after_window_close)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

        asyncio.run(run())

    def test_fujian_notification_wakes_while_browser_is_busy(self):
        from monitor import send_verification_notifications

        async def run():
            session = fujian_session.FujianSession(fujian_channels())
            sent = asyncio.Event()
            async def send(*args):
                sent.set()

            with (patch("monitor.settings", return_value={}),
                  patch("monitor.targets", return_value={"飞书": "https://example.test/"}),
                  patch("monitor.send_feishu", side_effect=send) as sender):
                async with session.lock:
                    task = asyncio.create_task(send_verification_notifications(session))
                    try:
                        await asyncio.sleep(0)
                        with connection() as db:
                            session.challenged(db, "fj-cg-notice")
                            incident = session.active(db)["id"]
                        await asyncio.sleep(0)
                        sender.assert_not_awaited()
                        session.block_observation = (incident, session.page, 0, True)
                        session.notification_ready.set()
                        await asyncio.wait_for(sent.wait(), timeout=2)
                        with connection() as db:
                            db.execute("UPDATE source_verifications SET recovered_at=?,reminder_sent_at=NULL",
                                       (stamp(),))
                        await send_verification_reminder(None, {}, {"飞书": "https://example.test/"}, session)
                        self.assertEqual(sender.await_count, 1)
                    finally:
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)

        asyncio.run(run())

    def test_fujian_confirmation_restarts_retries_and_pauses_when_reopened(self):
        from monitor import send_verification_confirmation

        source = next(s for s in read_sources() if s["id"] == "fj-cg")
        key = "fj-cg-correction"
        with connection() as db:
            old = fujian_session.record_challenge(db, key)
            db.execute("UPDATE source_verifications SET recovered_at=?,latest_checked_at=? WHERE id=?",
                       (stamp(), stamp(), old))
            db.execute("INSERT INTO source_verification_confirmations(verification_id,next_try) VALUES(?,?)",
                       (old, stamp()))
            current = fujian_session.record_challenge(db, key)
            db.execute("INSERT INTO source_verification_confirmations(verification_id,next_try) VALUES(?,?)",
                       (current, stamp()))
            db.execute("INSERT INTO source_verification_manual_evidence VALUES(?,?)", (current, stamp()))

        async def run():
            host = {"飞书": "https://example.test/feishu"}
            with patch("monitor.send_feishu", new_callable=AsyncMock) as sender:
                session = fujian_session.FujianSession({key: source["channels"][1]})
                await send_verification_confirmation(None, {}, host, session)
                sender.assert_not_awaited()
                with connection() as db:
                    db.execute("UPDATE source_verifications SET recovered_at=? WHERE id=?", (stamp(), current))
                sender.side_effect = ValueError("fixture failure")
                await send_verification_confirmation(None, {}, host, session)
                await send_verification_confirmation(None, {}, host, session)
                self.assertEqual(sender.await_count, 1)
                with connection() as db:
                    self.assertEqual(fujian_session.record_challenge(db, key), current)
                    db.execute("UPDATE source_verification_confirmations SET next_try=? WHERE verification_id=?",
                               (stamp(), current))
                sender.side_effect = None
                session = fujian_session.FujianSession({key: source["channels"][1]})
                await send_verification_confirmation(None, {}, host, session)
                self.assertEqual(sender.await_count, 1)
                with connection() as db:
                    db.execute("UPDATE source_verifications SET recovered_at=? WHERE id=?", (stamp(), current))
                await send_verification_confirmation(None, {}, host, session)
                await send_verification_confirmation(None, {}, host, session)
                self.assertEqual(sender.await_count, 2)
                self.assertEqual(sender.await_args.args[-1][:2], ["【验证已恢复】", "福建省政府采购网"])
                self.assertIn("验证栏目：更正公告", sender.await_args.args[-1])
                with connection() as db:
                    self.assertEqual(tuple(db.execute("""SELECT attempts,sent_at FROM
                        source_verification_confirmations WHERE verification_id=?""", (old,)).fetchone()), (0, None))

        asyncio.run(run())

    def test_fujian_navigation_failure_does_not_create_verification(self):
        source = next(source for source in read_sources() if source["id"] == "fj-cg")
        key = "fj-cg-notice"
        fetcher = type("Fetcher", (), {"fujian_session": fujian_session.FujianSession({})})()
        with patch("monitor.scan_list", side_effect=ValueError("ERR_CONNECTION_CLOSED")):
            asyncio.run(capture(fetcher, key, source, source["channels"][0], {}, {}))
        with connection() as db:
            self.assertIsNone(fujian_session.active_verification(db))
            self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 1)

    def test_shanghai_detail_backpressure_prioritizes_one_background_slot(self):
        targeted = "sh-gg-purchase"
        channels = {"other:0": None, targeted: None}
        draining = set()
        with connection() as db:
            enqueue(db, "other:0", [notice("other"), notice("other2")], "2026-11-24T09:00:00+08:00", 1)
            enqueue(db, targeted, [notice(str(i)) for i in range(80)], "2026-11-25T09:00:00+08:00", 1)
            enqueue(db, targeted, [notice("live")], stamp(), 0)
            selected = [job for _, job in ready_details(db, channels, {}, draining)]
            self.assertEqual([(row["channel"], row["priority"]) for row in selected],
                             [(targeted, 0), (targeted, 1), ("other:0", 1)])
            db.execute("DELETE FROM detail_jobs WHERE channel=? AND priority=1 AND url IN "
                       "(SELECT url FROM detail_jobs WHERE channel=? AND priority=1 ORDER BY url LIMIT 20)",
                       (targeted, targeted))
            self.assertEqual(ready_details(db, channels, {}, draining)[1][1]["channel"], targeted)
            db.execute("DELETE FROM detail_jobs WHERE channel=? AND url=?", (targeted, notice("79")["url"]))
            self.assertEqual(ready_details(db, channels, {}, draining)[1][1]["channel"], "other:0")

    def test_shanghai_rotating_links_share_checkpoint_and_pending_job(self):
        original = "https://ljsca.shggzy.com/jyxxzcgg/9193281?cExt=old"
        changed = original.replace("old", "different")
        anchor = shanghai_notice_path(f"window.open('{original}')")
        self.assertFalse(lost_overlap({"anchors": [anchor]}, [shanghai_notice_path(changed)]))
        self.assertTrue(lost_overlap({"anchors": [anchor]}, ["/jyxxzcgg/9193282"]))
        key = "sh-gg-purchase"
        row = notice("sh-c", url=original)
        with connection() as db:
            enqueue(db, key, [row], stamp(), 1, silent=True)
            enqueue(db, key, [dict(row, url=changed)], stamp(), 1, silent=True)
            self.assertEqual(db.execute("select url from detail_jobs").fetchone()[0], original)
            db.execute("UPDATE detail_jobs SET attempts=1")
            enqueue(db, key, [dict(row, url=changed)], stamp(), 0)
            self.assertEqual(tuple(db.execute("select url,priority,attempts from detail_jobs").fetchone()), (changed,0,0))

    def test_fujian_shell_cannot_create_notice_and_verified_body_is_accepted(self):
        row = notice("fj-empty", region="福建")
        shell = '<main><nav>福建公共资源交易网联系我们交易指南重要通知</nav><div class="ZFCG-business-detail">招标项目编号： 信息来源： 采购/资审公告 中标公告 采购合同 更正事项</div></main>'
        with self.assertRaises(FujianDetailUnavailable):
            fujian_detail(shell, row)
        body = '<div class="ZFCG-business-detail"><article><p>采购人：甲单位</p><p>采购项目编号：FJ-21</p><p>采购需求：消防设备采购，按公告规定提交响应文件。</p></article></div>'
        self.assertEqual(fujian_detail(body, row)["number"], "FJ-21")
        with connection() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)

    def test_fujian_recovery_does_not_choose_between_multiple_candidates(self):
        row = notice("bad", region="福建", number="FJ-21")
        candidates = [dict(row, url=notice(path)["url"]) for path in ("a", "b")]
        class Fixture:
            async def page(self, url, render, **kwargs):
                return '<div class="ZFCG-business-detail">采购项目编号：FJ-21<br>采购需求：消防设备采购，按公告规定提交响应文件。</div>', url
        async def listing(*_, **kwargs):
            return candidates, False
        with patch("collector.scan_list", listing):
            self.assertIsNone(asyncio.run(recover_fujian_detail(Fixture(), row, {"channels": [{}]})))

    def test_fujian_historical_merge_keeps_sent_event_and_old_detail(self):
        bad = notice("bad-fujian", buyer="", number="", region="福建")
        good = notice("valid-fujian", region="福建")
        with connection() as db:
            old_id = ingest(db, bad, "fj-gg", destinations=["飞书"])
            target_id = ingest(db, good, "fj-gg", silent=True)
            db.execute("UPDATE deliveries SET sent=?", ("2026-12-01T16:30:00+08:00",))
            sent = db.execute("SELECT * FROM deliveries").fetchone()[:]
            for _ in range(2):
                storage.review_fujian_link(db, bad["url"], good["url"])
            self.assertEqual(db.execute("SELECT * FROM deliveries").fetchone()[:], sent)
            self.assertEqual(db.execute("SELECT project_id FROM events").fetchone()[0], target_id)
        client = TestClient(app, base_url="http://127.0.0.1")
        result = client.get(f"/api/v1/notices/{old_id}").raise_for_status().json()
        self.assertEqual(result["project"]["id"], target_id)
        self.assertEqual({entry["url"] for entry in result["versions"]}, {good["url"]})
        self.assertEqual(client.get("/api/v1/notices").json()["total"], 1)
        workbook = load_workbook(io.BytesIO(client.get("/api/v1/export.xlsx").content), read_only=True)
        self.assertIn(good["url"], list(workbook.active.values)[1])
        workbook.close()

    def test_fujian_department_lists_ignore_hidden_pages_and_preserve_official_urls(self):
        configs = {src["id"]: src["channels"][0] for src in read_sources() if src["id"] in ("fj-yjt", "fj-zjt")}
        self.assertEqual(len(configs), 2)
        for key, channel in configs.items():
            visible = """<ul><li><span>2026-11-30</span><a href="./202611/t20261130_1.htm">消防装备采购意向</a></li>
                         <li><span>2026-11-28</span><a href="./202611/t20261128_2.htm">消防水泵采购询价比价通知书</a></li>
                         <li><span>2026-11-28</span><a href="./202611/t20261128_3.htm">消防水泵采购询价结果的公告</a></li></ul>"""
            hidden = """<ul style="display: none;"><li><span>2026-11-25</span>
                        <a href="./202611/t20261125_4.htm">其他消防设备采购意向</a></li></ul>"""
            group = 'list_base list_base_date_01' if key == "fj-yjt" else "gl_list1"
            contents = visible + hidden
            if key == "fj-zjt":
                contents = "<div>" + contents + "</div>"
            html = '<div class="' + group + '">' + contents + "</div>"
            rows, _ = list_rows(html, channel["url"], channel)
            self.assertEqual([row["kind"] for row in rows], ["采购意向", "询价"])
            self.assertEqual(rows[0]["url"], channel["url"] + "202611/t20261130_1.htm")
            self.assertEqual(rows[0]["published"][:10], "2026-11-30")
            item = notice(key, **dict(rows[0], region="福建", number=key))
            with connection() as db:
                project = ingest(db, item, key, silent=True)
                self.assertEqual(ingest(db, item, key, silent=True), project)
                self.assertEqual(db.execute("SELECT count(*) FROM notices WHERE project_id=?", (project,)).fetchone()[0], 1)
                self.assertEqual(db.execute("SELECT count(*) FROM events WHERE project_id=?", (project,)).fetchone()[0], 0)

    def test_zhejiang_procurement_codes_dates_and_canonical_urls(self):
        source = next(source for source in read_sources() if source["id"] == "zj-cg")
        channels = source["channels"][:2]
        lower = datetime(2026, 11, 30, 23, 59, tzinfo=TZ)
        upper = datetime(2026, 12, 1, 12, 30, tzinfo=TZ)
        times = [upper + timedelta(milliseconds=1), upper, datetime(2026, 12, 1, tzinfo=TZ),
                 lower, lower - timedelta(milliseconds=1)]
        seen = []

        def respond(request):
            query = json.loads(request.content)
            seen.append(query)
            self.assertEqual(request.url.path, "/portal/category")
            records = [dict(articleId=f"A+/={i}", title="消防装备采购公告", publishDate=int(at.timestamp()*1000),
                            projectCode=f"X{i}", purchaseName="某消防站") for i, at in enumerate(times)]
            return httpx.Response(200, json=dict(success=True, result=dict(data=dict(total=5, data=records))))

        async def inspect():
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                fetcher = type("Fixture", (), {"http": client})()
                for channel in channels:
                    rows, incomplete = await scan_list(fetcher, channel, lower, page_limit=1, until=upper)
                    self.assertFalse(incomplete)
                    self.assertEqual([row["number"] for row in rows], ["X1", "X2", "X3"])
                    self.assertEqual(rows[1]["published_precision"], "time")
                    html = '<a href="/site/detail?parentId=600007&amp;articleId=A%2b%2f%3d1">消防装备采购项目公告</a>'
                    previous, _ = list_rows(html, channel["url"], {"selector": "a", "kind": "招标"})
                    self.assertEqual(rows[0]["url"], previous[0]["url"])

        asyncio.run(inspect())
        self.assertEqual([query["categoryCode"] for query in seen], ["110-978863", "110-600268"])
        for query in seen:
            self.assertEqual((query["pageNo"], query["publishDateBegin"], query["publishDateEnd"]),
                             (1, "2026-11-30", "2026-12-01"))

    def test_zhejiang_procurement_legacy_cursor_and_failed_resume(self):
        channel = next(source for source in read_sources() if source["id"] == "zj-cg")["channels"][0]
        lower = datetime(2026, 11, 24, tzinfo=TZ)
        upper = lower + timedelta(hours=16)
        times = int((upper - timedelta(hours=1)).timestamp() * 1000)
        records = [dict(articleId=f"A{i}", title="消防采购项目公告", publishDate=times) for i in range(17)]
        calls = []
        mode = "missing"

        def respond(request):
            page = json.loads(request.content)["pageNo"]
            calls.append(page)
            if page == 2 and mode == "missing":
                return httpx.Response(200, json={"success": True})
            if page == 2 and mode == "repeat":
                return httpx.Response(200, json=dict(success=True, result=dict(data=dict(total=30, data=list(reversed(records[:15]))))))
            batch = records[(page-1)*15:page*15]
            return httpx.Response(200, json=dict(success=True, result=dict(data=dict(total=17, data=batch))))

        def load_job():
            with connection() as db:
                return db.execute("SELECT * FROM backfill_jobs").fetchone()

        def scan():
            with connection() as db:
                return db.execute("SELECT * FROM dated_list_scans").fetchone()

        async def step(job):
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                fetcher = type("Fixture", (), {"http": client})()
                await backfill_step(fetcher, job, channel)

        with connection() as db:
            db.execute("""INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
                          VALUES(?,?,?,?,?,?)""",
                       ("zj-cg-notice", stamp(lower), stamp(upper), 1,
                        storage.encode(dict(page=7, recognized=True, anchors=["old-browser-page"])), stamp()))
        asyncio.run(step(load_job()))
        job = load_job()
        self.assertEqual(calls, [1])
        self.assertEqual(json.loads(job["cursor"])["anchors"], ["old-browser-page"])
        self.assertEqual(scan()["confirmed_page"], 1)
        self.assertEqual((job["lower_bound"], job["upper_bound"], job["silent"]), (stamp(lower), stamp(upper), 1))
        after_anchor = now() + timedelta(minutes=1)
        with patch("storage.now", return_value=after_anchor):
            asyncio.run(step(job))
        self.assertIn("数据缺失", load_job()["error"])
        self.assertEqual(scan()["confirmed_page"], 1)
        with connection() as db:
            state = json.loads(db.execute("SELECT data FROM channels WHERE id='zj-cg-notice'").fetchone()[0])
            self.assertEqual(state["last_backfill_list"], stamp(after_anchor))
            self.assertLess(state["last_backfill_progress"]["time"], state["last_backfill_list"])
            db.execute("UPDATE dated_list_scans SET next_try=''")
        mode = "repeat"
        asyncio.run(step(load_job()))
        self.assertIn("总数变化", load_job()["error"])
        self.assertEqual(scan()["confirmed_page"], 0)
        with connection() as db:
            db.execute("UPDATE dated_list_scans SET next_try=''")
        mode = "valid"
        asyncio.run(step(load_job()))
        asyncio.run(step(load_job()))
        self.assertEqual(calls, [1, 1, 2, 1, 2, 1, 1, 2, 1])
        self.assertIsNone(load_job())
        with connection() as db:
            self.assertEqual(db.execute("SELECT count(*),sum(json_extract(data,'$.silent')) FROM detail_jobs").fetchone()[:],
                             (17, 17))

    def test_shared_date_pages_keep_window_semantics_and_cross_midnight(self):
        source = next(source for source in read_sources() if source["id"] == "zj-cg")
        channel = source["channels"][0]
        midnight = datetime(2026, 11, 28, tzinfo=TZ)
        requests = []
        records = [
            dict(articleId="history", title="消防采购公告", publishDate=int((midnight + timedelta(minutes=2)).timestamp()*1000)),
            dict(articleId="both", title="消防采购公告", publishDate=int((midnight + timedelta(minutes=10)).timestamp()*1000)),
        ]

        def respond(request):
            query = json.loads(request.content)
            day = query["publishDateBegin"]
            self.assertEqual(day, query["publishDateEnd"])
            requests.append((day, query["pageNo"]))
            rows = records if day == "2026-11-28" else []
            return httpx.Response(200, json=dict(success=True, result=dict(data=dict(total=len(rows), data=rows))))

        with connection() as db:
            db.executemany("""INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
                VALUES('zj-cg-notice',?,?,?,'{}',?)""", [
                (stamp(midnight - timedelta(minutes=10)), stamp(midnight + timedelta(minutes=10)), 1, stamp()),
                (stamp(midnight + timedelta(minutes=8)), stamp(midnight + timedelta(minutes=20)), 0, stamp()),
            ])
            history, live = db.execute("SELECT * FROM backfill_jobs ORDER BY id").fetchall()

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                fetcher = type("Fixture", (), {"http": client})()
                await backfill_step(fetcher, live, channel)
                with connection() as db:
                    self.assertEqual([row[0] for row in db.execute("SELECT id FROM backfill_jobs")], [history["id"]])
                    self.assertEqual({json.loads(row["data"])["silent"] for row in db.execute("SELECT * FROM detail_jobs")},
                                     {True, False})
                await backfill_step(fetcher, history, channel)

        asyncio.run(run())
        self.assertEqual(requests, [("2026-11-28", 1), ("2026-11-27", 1)])
        with connection() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 0)
            self.assertEqual([r[0] for r in db.execute("SELECT reason FROM dated_list_coverage ORDER BY day")],
                             ["empty", "last_page"])
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)

    def test_live_date_head_change_and_atomic_page_delivery(self):
        source = next(source for source in read_sources() if source["id"] == "sh-cg")
        channel = source["channels"][0]
        started = datetime(2026, 12, 2, 9, 20, tzinfo=TZ)
        published = started - timedelta(minutes=1)
        articles = ["a"]
        queries = []

        def respond(request):
            queries.append(json.loads(request.content)["pageNo"])
            rows = [dict(articleId=article, title="消防采购公告", publishDate=int(published.timestamp()*1000))
                    for article in articles]
            return httpx.Response(200, json=dict(success=True, result=dict(data=dict(total=len(rows), data=rows))))

        async def capture_window(client, at, before):
            fetcher = type("Fixture", (), {"http": client})()
            state = dict(baseline=stamp(started - timedelta(days=1)), last_list=stamp(before),
                         history_initialized=True)
            with (patch("monitor.now", return_value=at), patch("dated_scan.now", return_value=at),
                  patch("storage.now", return_value=at)):
                await capture(fetcher, "sh-cg-notice", source, channel, state, {})

        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                await capture_window(client, started, started - timedelta(minutes=5))
                articles.insert(0, "new")
                with patch("monitor.enqueue", side_effect=RuntimeError("injected detail failure")):
                    await capture_window(client, started + timedelta(minutes=5), started)
                with connection() as db:
                    scan = db.execute("SELECT * FROM dated_list_scans").fetchone()
                    self.assertEqual((scan["generation"], scan["total"]), (1, 1))
                    self.assertEqual(scan["confirmed_page"], 0)
                    self.assertEqual(db.execute("SELECT count(*) FROM dated_list_coverage").fetchone()[0], 1)
                    self.assertEqual(db.execute("SELECT count(*) FROM dated_coverage_invalidations").fetchone()[0], 1)
                    self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 2)
                await capture_window(client, started + timedelta(minutes=10), started)

        asyncio.run(run())
        self.assertEqual(queries, [1, 1, 1])
        with connection() as db:
            scan = db.execute("SELECT * FROM dated_list_scans").fetchone()
            self.assertEqual((scan["generation"], scan["total"]), (2, 2))
            self.assertEqual(db.execute("SELECT count(*) FROM backfill_jobs").fetchone()[0], 0)
            self.assertEqual([row[0] for row in db.execute("SELECT priority FROM detail_jobs")], [0, 0])
            last = db.execute("SELECT upper_bound FROM dated_list_coverage WHERE generation=2").fetchone()[0]
            self.assertEqual(last, dated_scan.format_bound(started + timedelta(minutes=10)))

    def test_first_week_backfill_gets_a_turn_under_low_latest_pressure(self):
        configs = {key: (source, channel)
                   for key, source, channel in source_list()}
        finish = datetime(2026, 12, 1, 10, tzinfo=TZ)
        new, *history = [dict(channel=key, silent=silent, cursor="{}", upper_bound=stamp(finish),
                              lower_bound=stamp(finish - duration))
                         for key, silent, duration in [
                             ("zj-cg-notice", 0, timedelta(minutes=25)),
                             ("zj-cg-intention", 1, timedelta(days=7)),
                             ("sh-cg-intention", 1, timedelta(days=7)),
                         ]]
        jobs = [new, *history]
        self.assertEqual(choose_backfill(jobs, configs, {}, set(), 2, {}), (new, False))
        self.assertEqual(choose_backfill(jobs, configs, {}, set(), 3, {"sh-cg-intention": 4}), (history[0], True))
        self.assertEqual(choose_backfill(jobs, configs, {}, {"zj-cg-intention"}, 3, {}), (history[1], True))

    def test_repost_package_correction_and_deadline(self):
        with connection() as db:
            project = ingest(db, notice("a"), "zj")
            self.assertEqual(project, ingest(db, notice("b"), "cn"))
            self.assertNotEqual(project, ingest(db, notice("separate", package="2"), "zj"))
            changed = "2026-12-07T09:00:00+08:00"
            ingest(db, notice("update", title="更正公告", kind="更正", content="", buyer="", number="",
                              related=[notice("a")["url"]], deadline=changed, budget=None,
                              published="2026-11-29T09:00:00+08:00"), "zj")
            self.assertEqual([tuple(row) for row in db.execute(
                "SELECT kind,json_extract(data,'$.source_url') FROM events WHERE project_id=? ORDER BY id", (project,))],
                [("新标讯", notice("a")["url"]), ("新标讯", notice("b")["url"]),
                 ("项目变更", notice("update")["url"])])
            change = json.loads(db.execute("SELECT data FROM events ORDER BY id DESC LIMIT 1").fetchone()[0])
            self.assertEqual(change["changes"]["递交截止"], [notice("a")["deadline"], changed])
            reminders(db, (), datetime.fromisoformat(changed) - timedelta(days=2))
            reminders(db, (), datetime.fromisoformat(changed) - timedelta(days=2))
            ingest(db, notice("stop", kind="终止", status="终止", deadline=None, budget=None,
                              published="2026-11-30T09:00:00+08:00"), "zj")
            reminders(db, (), datetime.fromisoformat(changed) - timedelta(hours=20))
            self.assertEqual(db.execute("SELECT count(*) FROM events WHERE kind='截止预警'").fetchone()[0], 1)

    def test_content_history_and_first_subscription_without_project_change(self):
        row = notice("noise", kind="采购意向")

        def extract_version(views, body):
            return extract(f"<article><p>浏览次数：{views}</p>{body}</article>", row, "浙江")

        initial = extract_version(3, "<p>本次项目拟采购一批相关管理用品，详细实施方案将另行公开。</p>")
        counter_changed = extract_version(144, "<p>本次项目拟采购一批相关管理用品，详细实施方案将另行公开。</p>")
        styled = extract_version(144, "<div>本次项目拟采购一批相关管理用品，\n<b>详细实施方案将另行公开。</b></div>")
        matched = extract_version(144, "<p>本次项目拟采购消防应急装备，详细实施方案将另行公开。</p>")
        # Keep the intent eligible for a first match based on its content alone.
        for item in (initial, counter_changed, styled, matched):
            item["title"] = "管理物资采购意向"
        with connection() as db:
            project = ingest(db, initial, "zj")
            self.assertIn("浏览次数：3", initial["content"])
            self.assertIn("浏览次数：144", counter_changed["content"])
            ingest(db, counter_changed, "zj")
            ingest(db, styled, "zj")
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM versions").fetchone()[0], 2)
            ingest(db, matched, "zj")
            ingest(db, matched, "zj")
            event, = db.execute("SELECT kind,data FROM events").fetchall()
            self.assertEqual(event["kind"], "新标讯")
            self.assertEqual(json.loads(event["data"])["changes"], {})
            item = json.loads(db.execute("SELECT data FROM projects WHERE id=?", (project,)).fetchone()[0])
            self.assertEqual(item["content"], matched["content"])
            ingest(db, dict(matched, content="采购消防应急装备及售后维护"), "zj")
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT count(*) FROM versions").fetchone()[0], 4)

    def test_enrichment_first_match_and_later_parser_failure(self):
        original = notice("fill", budget=None, deadline=None, buyer="", number="")
        exact = "2026-12-08T09:00:00+08:00"
        with connection() as db:
            db.execute("UPDATE rules SET data=? WHERE id=1",
                       (json.dumps(dict(storage.DEFAULT, unknown_budget=False)),))
            project = ingest(db, original, "zj")
            filled = dict(original, budget=2_750_000, deadline=exact, buyer="某消防救援站")
            ingest(db, filled, "zj", enrichment=True)
            kind, data = db.execute("SELECT kind,data FROM events").fetchone()
            self.assertEqual(kind, "新标讯")
            self.assertEqual(json.loads(data)["changes"], {})
            reminders(db, (), datetime.fromisoformat(exact) - timedelta(days=2))
            failed = dict(original, kind="更正", evidence={"deadline": {"status": "日期不一致，待核"}})
            ingest(db, failed, "zj")
            current = json.loads(db.execute("SELECT data FROM projects WHERE id=?", (project,)).fetchone()[0])
            self.assertEqual((current["budget"], current["deadline"], current["buyer"]),
                             (2_750_000, exact, "某消防救援站"))
            self.assertEqual([r[0] for r in db.execute("SELECT kind FROM events ORDER BY id")], ["新标讯", "截止预警"])

    def test_correction_noise_and_structured_amount_changes(self):
        original = notice("original", budget=2_750_000, ceiling=2_800_000, deadline=None,
                          package_budgets=[dict(package="包1", amount=800_000, ceiling=850_000),
                                           dict(package="包2", amount=400_000)])
        body = "采购需求：" + "模拟采购正文" * 100
        updated = notice("correction", kind="更正", content=body, correction="浏览次数：144\n" + body,
                         budget=None, deadline=None, related=[original["url"]])
        requirement_table = [[["序号", "更正事项", "更正前内容", "更正后内容"],
                              ["1", "采购需求", "旧要求", "示例预算金额：299万元，投标截止时间：2026-12-09"]]]
        parsed = parse_fields("采购需求示例预算金额：299万元，投标截止时间：2026-12-09",
                              updated["url"], kind="更正", tables=requirement_table)
        self.assertIsNone(parsed["budget"])
        self.assertIsNone(parsed["deadline"])
        with connection() as db:
            project = ingest(db, original, "zj", silent=True)
            ingest(db, updated, "zj")
            ingest(db, dict(updated, correction="正文调整：" + body, **{
                "budget": parsed["budget"], "deadline": parsed["deadline"], "evidence": parsed["evidence"],
            }), "zj")
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)
            revised = dict(updated, content=body + "修订", budget=3_000_000, ceiling=3_050_000,
                           deadline="2026-12-08T09:00:00+08:00",
                           package_budgets=[dict(package="包1", amount=900_000),
                                            dict(package="包2", ceiling=500_000)])
            ingest(db, revised, "zj")
            ingest(db, revised, "zj")
            event, = db.execute("SELECT kind,data FROM events").fetchall()
            data = json.loads(event["data"])
            self.assertEqual(set(data["changes"]), {"预算", "最高限价", "分包金额"})
            self.assertEqual(data["changes"]["预算"], [2_750_000, 3_000_000])
            self.assertEqual(data["changes"]["分包金额"],
                             [[dict(package="包1", amount=800_000)], [dict(package="包1", amount=900_000)]])
            self.assertEqual(data["package_budgets"][0]["ceiling"], 850_000)
            self.assertEqual(data["package_budgets"][1]["amount"], 400_000)
            message = "\n".join(feishu_lines(event["kind"], data))
            self.assertIn("项目预算：275万元 → 300万元", message)
            self.assertIn("最高限价：280万元 → 305万元", message)
            self.assertIn("包1预算：80万元 → 90万元", message)
            self.assertIn("递交截止：2026-12-08 09:00", message)
            self.assertIn("查看原文：" + updated["url"], message)
            self.assertNotIn("模拟采购正文", message)
            ingest(db, dict(revised, budget=3_100_000), "zj", silent=True)
            self.assertEqual(db.execute("SELECT count(*) FROM events WHERE project_id=?", (project,)).fetchone()[0], 1)

    def test_date_only_and_status_updates(self):
        original = notice("original", deadline=None, **{"evidence": {"deadline": {"status": "仅日期", "date": "2026-12-08"}}})
        with connection() as db:
            project = ingest(db, original, "zj", silent=True)
            ingest(db, dict(original, evidence={"deadline": {"status": "日期不一致，待核"}}), "zj")
            current = json.loads(db.execute("SELECT data FROM projects WHERE id=?", (project,)).fetchone()[0])
            self.assertEqual(storage.deadline_value(current), "2026-12-08")
            revised = dict(original, deadline="2026-12-12T09:00:00+08:00", evidence={})
            ingest(db, revised, "zj")
            self.assertEqual(json.loads(db.execute("SELECT data FROM events").fetchone()[0])["changes"]["递交截止"],
                             ["2026-12-08", revised["deadline"]])
            for action in ("暂停", "恢复", "终止"):
                row = notice(action, title=f"消防应急装备采购项目{action}公告", kind="更正")
                item = extract(f"<article><h1>{row['title']}</h1><p>项目编号：PRJ-2026-1</p>"
                               "<p>本次公告事项以采购人正式通知为准。</p></article>", row, "浙江")
                item.update(related=[original["url"]], package="1")
                self.assertEqual(item["status"], action)
                ingest(db, item, "zj")
            changes = [json.loads(row["data"])["changes"] for row in db.execute("SELECT data FROM events ORDER BY id")]
            self.assertEqual([change["状态"] for change in changes[1:]],
                             [["正常采购", "暂停"], ["暂停", "恢复"], ["恢复", "终止"]])

    def test_mock_feishu_delivery_uses_source_and_skips_obsolete_reminders(self):
        clock = datetime(2026, 12, 7, 10, tzinfo=TZ)
        self.enterContext(patch.object(storage, "now", return_value=clock))
        original = notice("original", budget=2_750_000, deadline="2026-12-08T09:00:00+08:00")
        changed = notice("extended", kind="更正", budget=3_000_000, deadline="2026-12-10T09:00:00+08:00",
                         correction="模拟全文" * 100, published="2026-12-06T09:00:00+08:00")
        stopped = notice("terminated", kind="终止", status="终止", budget=None, deadline=None,
                         published="2026-12-07T09:00:00+08:00")
        feishu = ("飞书",)
        with connection() as db:
            project = ingest(db, original, "zj", silent=True)
            reminders(db, feishu, clock)
            for _ in range(31):
                storage.emit(db, project, "项目变更", dict(original, changes={"采购内容": ["旧正文", "新正文"]}), feishu)
            ingest(db, changed, "zj-cg", destinations=feishu)
            reminders(db, feishu, clock)
            ingest(db, stopped, "zj", destinations=feishu)
            intent = notice("intent", kind="采购意向", number="STAGE", budget=None, deadline=None)
            ingest(db, intent, "zj", silent=True)
            ingest(db, notice("formal", number="STAGE", related=[intent["url"]]), "zj", destinations=feishu)
        payloads = []

        def handler(request):
            payloads.append(json.loads(request.content))
            return httpx.Response(200, json={"code": 0})

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        with patch.object(monitor, "targets", return_value={"飞书": "https://example.org/mock"}), \
                patch.object(monitor.httpx, "AsyncClient", return_value=client):
            asyncio.run(monitor.send_due({"FEISHU_SECRET": "mock"}))
        change, termination, stage = [payload["content"]["text"] for payload in payloads]
        self.assertTrue(all(payload["msg_type"] == "text" for payload in payloads))
        self.assertIn("递交截止：2026-12-08 09:00 → 2026-12-10 09:00", change)
        self.assertIn("来源：浙江政府采购网", change)
        self.assertTrue(change.endswith("查看原文：" + changed["url"]))
        self.assertNotIn("模拟全文", change)
        self.assertIn("【项目终止】", termination)
        self.assertIn("项目状态：正常采购 → 终止", termination)
        self.assertTrue(termination.endswith("查看原文：" + stopped["url"]))
        self.assertIn("公告阶段：采购意向 → 正式采购", stage)
        self.assertTrue(stage.endswith("查看原文：" + notice("formal")["url"]))
        with connection() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM deliveries WHERE sent IS NULL AND attempts=0").fetchone()[0], 31)
            cancelled = db.execute("SELECT count(*) FROM deliveries WHERE error LIKE '已取消，截止%'").fetchone()[0]
            self.assertEqual(cancelled, 2)

    def test_feishu_notice_layout_and_date_precision(self):
        item = notice("real-style", title="道路日常养护采购公告", budget=1_250_500, ceiling=5000,
                      deadline=None, published_precision="date",
                      evidence={"deadline": {"status": "仅日期", "date": "2026-12-24"}},
                      content="浏览次数：144\n简要规格描述：负责市政道路巡视、病害维修及汛期应急抢险。\n返回首页",
                      package_budgets=[dict(package=str(index), amount=index * 5000) for index in range(1, 5)])
        self.assertEqual(feishu_lines("新标讯", item, source_name="浙江政府采购网"), [
            "【新采购公告 · 招标】", "道路日常养护采购公告", "",
            "递交截止：2026-12-24（时间待核）", "项目预算：125.05万元", "最高限价：5,000元",
            "地区：浙江", "采购单位：某消防救援站", "发布时间：2026-11-28", "",
            "采购内容摘录", "负责市政道路巡视、病害维修及汛期应急抢险。", "",
            "分包金额（已提取 4 个，展示前 3 个）", "分包1：5,000元", "分包2：1万元", "分包3：1.5万元", "",
            "来源：浙江政府采购网", "查看原文：" + item["url"],
        ])
        intent = dict(item, kind="采购意向", title="长" * 110, buyer="", budget=None, ceiling=None,
                      evidence={}, package_budgets=[], content="浏览次数：3\n返回首页")
        self.assertEqual(feishu_lines("新标讯", intent), [
            "【采购意向】", "长" * 99 + "…", "", "项目预算：待核", "地区：浙江", "发布时间：2026-11-28",
            "", "查看原文：" + intent["url"],
        ])
        self.assertEqual(display_amount(0), "0元")
        self.assertEqual(display_amount(1423433.4), "142.34334万元")

    def test_feishu_reminder_uses_exact_remaining_time_and_status_template(self):
        deadline = "2026-12-08T09:00:30+08:00"
        item = notice("deadline", deadline=deadline, budget=None, hours=24)
        for clock, remaining in (
            ("2026-12-05T09:00:30+08:00", "约 72 小时 0 分"),
            ("2026-12-07T09:00:31+08:00", "约 23 小时 59 分"),
            ("2026-12-08T09:00:01+08:00", "不足 1 分钟"),
        ):
            lines = feishu_lines("截止预警", item, clock=datetime.fromisoformat(clock))
            self.assertEqual(lines[:5], ["【递交截止预警】", item["title"], "",
                                        "剩余时间：" + remaining, "递交截止：2026-12-08 09:00:30"])
            self.assertNotIn("项目预算：待核", lines)
        for old, new, heading in (("正常采购", "暂停", "项目暂停"), ("暂停", "恢复", "项目恢复")):
            lines = feishu_lines("项目变更", dict(item, changes={"状态": [old, new]}))
            self.assertEqual(lines[:5], [f"【{heading}】", item["title"], "", f"项目状态：{old} → {new}",
                                        f"原递交截止：2026-12-08 09:00:30，以{new}公告为准"])

    def test_feishu_payload_preserves_project_changes_when_packages_overflow(self):
        rows = [dict(package=f"{index}号" + "分" * 56, amount=10_000) for index in range(120)]
        item = notice("large", changes={"预算": [2_750_000, 3_000_000],
                                       "分包金额": [rows, [dict(row, amount=20_000) for row in rows]]})
        lines = fit_feishu_lines("项目变更", item, source_name=None, clock=None)
        rendered = "\n".join(lines)
        self.assertLess(len(rendered.encode()), MAX_PAYLOAD_BYTES - 128)
        self.assertIn("项目预算：275万元 → 300万元", lines)
        self.assertRegex(rendered, r"其余 [1-9]\d* 项分包金额变化见原文")
        self.assertEqual(lines[-1], "查看原文：" + item["url"])

    def test_intent_transition_and_silent_backfill(self):
        with connection() as db:
            intent = notice("intent", kind="采购意向", deadline=None, budget=None, number="", package="")
            project = ingest(db, intent, "zj", True)
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)
            formal = notice("formal", package="", published="2026-11-30T09:00:00+08:00", related=[intent["url"]])
            self.assertEqual(project, ingest(db, formal, "zj"))
            self.assertEqual(project, ingest(db, dict(formal, url=notice("repost")["url"], related=[]), "cn"))
            self.assertEqual(db.execute("SELECT kind FROM events").fetchone()[0], "采购阶段更新")

    def test_api_rules_events_and_excel(self):
        with connection() as db:
            ingest(db, notice("a"), "zj")
            ingest(db, notice("b", number="PRJ-2", title="学校桌椅采购", content="桌椅"), "zj")
        client = TestClient(app, base_url="http://127.0.0.1")
        self.assertEqual(client.get("/").status_code, 200)
        self.assertEqual(client.get("/api/v1/notices").json()["total"], 1)
        rows = client.get("/api/v1/events?limit=1").json()
        self.assertEqual(len(rows["items"]), 1)
        self.assertEqual(client.get(f"/api/v1/events?after={rows['next_cursor']}").json()["items"], [])
        report = client.get("/api/v1/export.xlsx")
        workbook = load_workbook(io.BytesIO(report.content), read_only=True)
        self.assertEqual(len(list(workbook.active.values)), 2)
        criteria = client.get("/api/v1/rule").json()["rule"]
        criteria["exclude"] = ["应急装备"]
        self.assertEqual(client.post("/api/v1/rule/preview", json=criteria).json()["total"], 0)
        self.assertEqual(client.put("/api/v1/rule", json=criteria).status_code, 200)
        self.assertEqual(client.get("/api/v1/notices").json()["total"], 0)

    def test_unknown_buyer_is_opt_in_and_keeps_other_filters(self):
        with connection() as db:
            ingest(db, notice("unknown-buyer", buyer="", budget=None), "zj")
            ingest(db, notice("matching-buyer", buyer="甲消防站", number="A"), "zj")
            ingest(db, notice("different-buyer", buyer="乙消防站", number="B"), "zj")
            ingest(db, notice("wrong-content", buyer="", content="办公桌椅", number="C"), "zj")
        client = TestClient(app, base_url="http://127.0.0.1")
        criteria = client.get("/api/v1/rule").json()["rule"]
        criteria.pop("unknown_buyer")
        criteria.update(buyer="甲消防站", content="装备", minimum=90000)
        preview = "/api/v1/rule/preview"
        self.assertEqual(client.post(preview, json=criteria).json()["total"], 1)
        criteria["unknown_buyer"] = True
        self.assertEqual(client.post(preview, json=criteria).json()["total"], 2)
        self.assertEqual(client.post(preview, json=dict(criteria, unknown_budget=False)).json()["total"], 1)
        self.assertEqual(client.put("/api/v1/rule", json=criteria).status_code, 200)
        self.assertEqual(client.get("/api/v1/notices").json()["total"], 2)

    def test_draft_preview_counts_project_changes_without_saving(self):
        with connection() as db:
            saved_id = ingest(db, notice("saved", content="采购消防水泵"), "zj")
            draft_id = ingest(db, notice("draft", number="B2", title="水泵项目", content="水泵"), "zj")
            ingest(db, notice("excluded", number="C3", title="消防设备", content="消防应急装备"), "zj")
        client = TestClient(app, base_url="http://127.0.0.1")
        criteria = client.get("/api/v1/rule").json()["rule"]
        client.put("/api/v1/rule", json=dict(criteria, content="水泵")).raise_for_status()
        before = client.get("/api/v1/rule").json()["rule"]
        self.assertEqual([row["id"] for row in client.get("/api/v1/notices").json()["items"]], [saved_id])
        draft = dict(before, include=["水泵"], exclude=["消防"])
        response = client.post("/api/v1/rule/preview", json=draft).raise_for_status().json()
        self.assertEqual({key: response[key] for key in ("saved_total", "total", "added_total", "removed_total")},
                         dict(saved_total=1, total=1, added_total=1, removed_total=1))
        self.assertEqual([row["id"] for row in response["items"]], [draft_id])
        self.assertEqual(client.get("/api/v1/rule").json()["rule"], before)
        self.assertEqual([row["id"] for row in client.get("/api/v1/notices").json()["items"]], [saved_id])

    def test_budget_evidence_and_matching_boundaries(self):
        url = "https://example.org/detail/project"
        for text, reason in (
            ("项目预算：未披露", "原文明确未披露"),
            ("采购预算不公开", "原文明确未披露"),
            ("项目预算（元）：详见采购文件", "已识别预算表述，未能提取金额"),
            ("项目预算：3万元\n项目预算：5万元", "金额不一致，待核"),
        ):
            with self.subTest(text=text):
                result = parse_fields(text, url)
                self.assertIsNone(result["budget"])
                self.assertEqual(result["evidence"]["budget"]["status"], reason)
                self.assertIn(result["evidence"]["budget"]["raw"], text.replace("（", "(").replace("）", ")").replace("：", ":").replace("\n", " / "))
        limits = parse_fields("最高限价：500元\n合同包1预算金额：400元", url)
        self.assertNotIn("budget", limits["evidence"])
        self.assertEqual(limits["ceiling"], 500)
        self.assertEqual(limits["package_budgets"][0]["amount"], 400)
        with connection() as db:
            criteria = dict(storage.rule(db), minimum=400, maximum=500)
        for amount, expected in ((399, False), (400, True), (500, True), (501, False), (None, True)):
            self.assertEqual(storage.matches(notice("budget", budget=amount), criteria), expected)
        self.assertFalse(storage.matches(notice("budget", **limits), dict(criteria, unknown_budget=False)))
        self.assertFalse(storage.matches(notice("budget", **limits),
                                         dict(criteria, minimum=None, maximum=None, unknown_budget=False)))

    def test_delivery_status_explains_wrong_bot_without_exposing_credentials(self):
        client = TestClient(app, base_url="http://127.0.0.1")
        conf = dict(FEISHU_WEBHOOK="https://oapi.dingtalk.com/robot/send?access_token=fixture-token",
                    FEISHU_SECRET="fixture-secret", EVENT_WEBHOOK="", EVENT_SECRET="")
        with patch("webapp.settings", return_value=conf):
            result = client.get("/api/v1/deliveries").json()
            self.assertEqual(result["destinations"], [])
            self.assertIn("钉钉机器人地址", result["feishu_status"])
            self.assertNotIn("fixture-token", str(result))
            self.assertNotIn("fixture-secret", str(result))
        conf["FEISHU_WEBHOOK"] = "https://open.feishu.cn/open-apis/bot/v2/hook/fixture-token"
        with patch("webapp.settings", return_value=conf):
            result = client.get("/api/v1/deliveries").json()
            self.assertEqual(result["destinations"], ["飞书"])
            self.assertEqual(result["feishu_status"], "已启用飞书")

    def test_public_markup_five_types_and_deadline(self):
        labels = {"招标": "招标公告", "竞争性磋商": "竞争性磋商公告", "询价": "询价公告",
                  "采购意向": "采购意向", "更正": "更正公告"}
        for index, (kind, label) in enumerate(labels.items()):
            href = f"/detail/{index}"
            title = f"森林消防装备购置项目{label}"
            html = f'<ul><li><a href="{href}">{title}</a>2026-11-28 09:00</li></ul>'
            rows, _ = list_rows(html, "https://example.org", {})
            self.assertEqual(rows[0]["kind"], kind)
            item = extract(f"""<article><h1>{title}</h1><p>采购人：某消防救援站</p>
             <p>项目编号：X1</p><p>预算金额：10万元</p><p>报名截止时间：2026-11-29 08:00</p>
             <p>提交响应文件截止时间：2026-12-04 09:15</p><p>采购需求：消防器材</p>
             <a href="/files/r.pdf">采购文件</a></article>""", rows[0], "浙江")
            self.assertEqual(item["budget"], 100000)
            self.assertEqual(item["attachments"], ["https://example.org/files/r.pdf"])
            expected = None if kind == "采购意向" else datetime(2026,12,4,9,15,tzinfo=TZ).isoformat()
            self.assertEqual(item["deadline"], expected)

    def test_deadline_from_readable_attachment(self):
        class AttachmentFetcher:
            async def page(self, url):
                return """<article><h1>消防器材招标公告</h1>
                    <p>采购人：某单位</p><p>项目编号：A-002</p>
                    <a href="/文件.pdf">投标附件</a></article>""", url

            async def pdf(self, _):
                return "预算金额：80万元\n提交投标文件截止时间：2026年12月8日 09:30"

        record = asyncio.run(detail(AttachmentFetcher(), dict(url="https://example.org/detail/2", title="消防器材招标公告",
                            published="2026-11-30T11:00:00+08:00"), {"id": "local", "region": "浙江"}, {}))
        self.assertEqual(record["budget"], 800000)
        self.assertEqual(record["deadline"], "2026-12-08T09:30:00+08:00")
        self.assertEqual(record["evidence"]["deadline"]["origin"], "PDF 附件")

    def test_new_source_list_columns_and_correction_publication(self):
        channel = dict(selector='li a[href]', title_selector="span:last-child",
                       published_selector="time", number_selector="strong", kind="招标", min_title=5)
        rows, _ = list_rows("""<li><strong>GC2026JC07958</strong><a href="/detail?bulletinId=sample">
            <span>货物</span><span>无人机设备采购</span></a><time>2026-12-01</time>
            <p>投标截止时间：2026-12-08 10:00</p></li>""", "https://example.org/list", channel)
        self.assertEqual(rows[0]["published"], "2026-12-01T00:00:00+08:00")
        self.assertEqual(rows[0]["number"], "GC2026JC07958")
        row = dict(rows[0], title="无人机采购项目", kind="更正", fixed_kind=True, publication_authoritative=True)
        result = extract("""<h1>交易信息</h1><p>发布时间：2026-11-25</p><div id="notice">
          <p>原公告的采购项目编号：GC2026JC07958</p><p>采购单位：某救援队</p>
          <p>原响应文件递交截止时间：2026-12-08 10:00</p>
          <p>新响应文件递交截止时间：2026-12-09 12:00</p></div>""", row, "福建", "#notice")
        self.assertEqual(result["title"], row["title"])
        self.assertEqual(result["published"], row["published"])
        self.assertEqual(result["kind"], "更正")
        self.assertEqual(result["buyer"], "某救援队")
        self.assertEqual(result["deadline"], "2026-12-09T12:00:00+08:00")

    def test_ccgp_correction_column_ignores_navigation_news(self):
        html = """<ul><li><a href="/news/202611/t20261106_27631900.htm">中国国际公共采购论坛在上海举办</a></li>
        <li><a href="/cggg/dfgg/gzgg/202612/t20261201_27787795.htm">消防装备采购项目的更正公告</a>
        <time>2026-12-01 13:05</time></li></ul>"""
        rows, _ = list_rows(html, "https://www.ccgp.gov.cn/cggg/dfgg/gzgg/index.htm",
                            {"ccgp": True, "kind": "更正"})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["kind"], "更正")
        self.assertEqual(rows[0]["published"], "2026-12-01T13:05:00+08:00")

    def test_distinguish_money_and_time_fields(self):
        text = """项目总预算金额（元）：2,000,000.00
        最高限价（万元）：标项一：70；标项二：90
        标项一
        预算金额：80万元
        标项二
        预算金额：1.2百万元
        二、投标安排
        报名截止时间：2026-12-05 09:00
        标书售卖截止时间：2026-12-06 19:00
        投标文件递交的截止时间（投标截止时间，下同）：2026-12-10
        开标时间：2026-12-10 10:00
        """
        values = parse_fields("\n".join(line.strip() for line in text.splitlines()), "https://example.org")
        self.assertEqual(values["budget"], 2_000_000)
        self.assertIsNone(values["ceiling"])
        self.assertEqual(values["package_budgets"][0]["amount"], 800_000)
        self.assertEqual(values["package_budgets"][0]["ceiling"], 700_000)
        self.assertIsNone(values["deadline"])
        self.assertEqual(values["evidence"]["deadline"]["date"], "2026-12-10")
        self.assertEqual(values["registration_deadline"], "2026-12-05T09:00:00+08:00")
        self.assertEqual(values["document_deadline"], "2026-12-06T19:00:00+08:00")
        self.assertEqual(values["opening_at"], "2026-12-10T10:00:00+08:00")

    def test_qualified_correction_replaces_old_deadline(self):
        url = "https://example.org/detail/correction"
        tables = [[["序号", "更正项", "更正前内容", "更正后内容"],
                   ["1", "投标截止时间", "2026年12月4日 09:00", "2026年12月6日 14:35"]]]
        revised = parse_fields("", url, kind="更正", tables=tables)
        self.assertEqual(revised["deadline"], "2026-12-06T14:35:00+08:00")
        inline = parse_fields("原投标截止时间：2026-12-04 09:00，延期至2026-12-06 14:35。", url, kind="更正")
        self.assertEqual(inline["deadline"], revised["deadline"])
        day_only = parse_fields("投标截止时间：2026-12-06", url, kind="更正")
        with connection() as db:
            original = notice("original")
            project_id = ingest(db, original, "zj")
            corrected = notice("one", kind="更正", published="2026-12-01T08:00:00+08:00", **day_only)
            ingest(db, corrected, "zj")
            current = json.loads(db.execute("SELECT data FROM projects WHERE id=?", (project_id,)).fetchone()[0])
            self.assertIsNone(current["deadline"])
            self.assertEqual(current["evidence"]["deadline"]["status"], "仅日期")
            reminders(db, (), datetime(2026, 12, 3, tzinfo=TZ))
            self.assertEqual(db.execute("SELECT count(*) FROM events WHERE kind='截止预警'").fetchone()[0], 0)

    def test_repost_cosmetic_content_and_silent_field_upgrade(self):
        with connection() as db:
            original = notice("original", content="采购：消防装备", budget=None)
            project_id = ingest(db, original, "zj")
            mirror = notice("republished", content="转载版本描述不同", budget=300_000)
            self.assertEqual(ingest(db, mirror, "second"), project_id)
            expected = [("新标讯", original["url"]), ("新标讯", mirror["url"])]
            events = "SELECT kind,json_extract(data,'$.source_url') FROM events ORDER BY id"
            self.assertEqual([tuple(row) for row in db.execute(events)], expected)
            upgraded = dict(original, budget=300_000, evidence={"budget": {
                "url": original["url"], "origin": "公告正文", "raw": "采购预算300000元", "status": "已提取"}})
            ingest(db, upgraded, "zj", silent=True)
            project = json.loads(db.execute("SELECT data FROM projects WHERE id=?", (project_id,)).fetchone()[0])
            self.assertEqual(project["budget"], 300_000)
            self.assertEqual(project["evidence"]["budget"]["url"], original["url"])
            self.assertEqual([tuple(row) for row in db.execute(events)], expected)

    def test_live_priority_and_persistent_backfill_retry(self):
        source = dict(id="test", name="测试源", region="浙江")
        channel = dict(name="招标", url="https://example.org")
        live = notice("current", published=stamp(now() + timedelta(seconds=30)))
        later = notice("second", published=stamp(now() + timedelta(minutes=1)), number="NEW")
        historic = notice("history", published=stamp(now() - timedelta(days=2)), number="OLD")
        keys = []

        async def listing(*args, cursor, until=None, on_page=None, **kwargs):
            cursor.update(recognized=True, page=cursor.get("page", 0) + 1)
            if until:
                keys.append(cursor["page"])
                return [historic], cursor["page"] == 1
            rows = [live] if not keys else [later, live]
            cursor["tail"] = [row["url"] for row in rows]
            on_page(rows)
            return rows, not keys

        async def fetched(_, row, *_args):
            if row["url"] == live["url"] and not keys:
                raise ValueError("临时失败")
            return row.copy()

        async def scenario():
            config = settings()
            await capture(None, "test:0", source, channel, {}, config)
            with connection() as db:
                job = db.execute("SELECT * FROM backfill_jobs").fetchone()
                failed = db.execute("SELECT * FROM detail_jobs WHERE url=?", (live["url"],)).fetchone()
            await process_detail(None, failed, source, channel, config)
            await backfill_step(None, job, channel)
            with connection() as db:
                state = json.loads(db.execute("SELECT data FROM channels").fetchone()[0])
                resumed = db.execute("SELECT * FROM backfill_jobs").fetchone()
            await capture(None, "test:0", source, channel, state, config)
            with connection() as db:
                next_item = db.execute("SELECT * FROM detail_jobs WHERE next_try<=? ORDER BY priority LIMIT 1", (stamp(),)).fetchone()
                self.assertEqual(next_item["url"], later["url"])
            await process_detail(None, next_item, source, channel, config)
            await backfill_step(None, resumed, channel)
            with connection() as db:
                self.assertEqual(db.execute("SELECT attempts FROM detail_jobs WHERE url=?", (live["url"],)).fetchone()[0], 1)
                remaining = db.execute("SELECT * FROM backfill_jobs").fetchall()
                self.assertEqual(len(remaining), 1)
                self.assertEqual(remaining[0]["upper_bound"], state["baseline"])
                self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 1)
                self.assertEqual(keys, [1, 2])

        with patch("monitor.scan_list", listing), patch("monitor.detail_body", fetched):
            asyncio.run(scenario())

    def test_known_last_page_still_schedules_backfill(self):
        row = notice("known", published=stamp())
        baseline = stamp(now() - timedelta(days=1))
        state = dict(baseline=baseline, history_initialized=True)
        state_save("test:0", state)
        with connection() as db:
            enqueue(db, "test:0", [row], stamp(), 0)
        cutoffs = []

        async def listing(*args, cursor, on_page, **kwargs):
            cutoffs.append(args[2])
            cursor.update(recognized=True, tail=[row["url"]])
            on_page([row])
            return [row], True

        with patch("monitor.scan_list", listing):
            asyncio.run(capture(None, "test:0", dict(name="测试源"), dict(name="公告"), state, {}))
        with connection() as db:
            job = db.execute("SELECT lower_bound,silent FROM backfill_jobs").fetchone()
            self.assertEqual(tuple(job), (stamp(datetime.fromisoformat(baseline) - timedelta(minutes=30)), 0))
            self.assertEqual(stamp(cutoffs[0]), job["lower_bound"])

    def test_unrecognized_http_page_preserves_backfill_cursor(self):
        seed = "https://example.org/index.htm"
        next_url = "https://example.org/index_1.htm"

        class FixtureFetcher:
            async def page(self, url):
                return ('<a href="/index_1.htm">下一页</a>' if url == seed else "<h1>临时错误</h1>", url)

        cursor = {}
        rows, incomplete = asyncio.run(scan_list(FixtureFetcher(), dict(url=seed), now(), cursor=cursor))
        self.assertEqual(rows, [])
        self.assertTrue(incomplete)
        self.assertIn("blocked", cursor)
        self.assertEqual(cursor["queue"], [(next_url, 1)])

    def test_inflight_silent_job_cannot_consume_live_update(self):
        listed = notice("updated", published=stamp(now() - timedelta(minutes=1)))
        latest = dict(listed, published=stamp())
        with connection() as db:
            enqueue(db, "test:0", [listed], stamp(), 0, silent=True)
            stale = db.execute("SELECT * FROM detail_jobs").fetchone()
            db.execute("UPDATE detail_jobs SET attempts=3,next_try=?", (stamp(now() + timedelta(hours=1)),))
        with connection() as db:
            enqueue(db, "test:0", [latest], stamp(), 0)

        async def fetched(*_):
            return listed.copy()

        with patch("monitor.detail_body", fetched):
            asyncio.run(process_detail(None, stale, dict(id="test"), {}, {}))
        with connection() as db:
            job = db.execute("SELECT * FROM detail_jobs").fetchone()
            self.assertEqual(job["attempts"], 0)
            self.assertLessEqual(job["next_try"], stamp())
            self.assertEqual(json.loads(job["data"]), dict(latest, silent=False))
            self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 0)

    def test_pagination_failure_and_restart_replay_confirmed_page(self):
        seed = "https://example.org/index.htm"
        next_url = "https://example.org/index_1.htm"
        channel = dict(name="采购公告", url=seed, kind="招标")
        source = dict(id="test", name="测试源")
        first_seen = stamp(now() - timedelta(minutes=3))
        older = stamp(now() - timedelta(days=3))
        base = f'<div><a href="/detail/first">消防设备采购项目招标公告</a>{first_seen}</div>'
        first = base + '<a href="/index_1.htm">下一页</a>'
        last = f'<div><a href="/detail/old">历史消防设备采购项目招标公告</a>{older}</div>'

        class Pages:
            def __init__(self, failure=None):
                self.failure = failure
                self.calls = []

            async def page(self, url):
                self.calls.append(url)
                if url == seed:
                    return first, url
                if isinstance(self.failure, BaseException):
                    raise self.failure
                return (base if self.failure == "repeat" else last), url

        request = httpx.Request("GET", next_url)
        missing = httpx.HTTPStatusError("404", request=request, response=httpx.Response(404, request=request))
        for index, failure in enumerate((httpx.ReadTimeout("超时"), missing, "repeat", asyncio.CancelledError())):
            with self.subTest(failure=failure):
                key = f"test:{index}"
                state = dict(baseline=stamp(now() - timedelta(days=1)), last_list=first_seen,
                             history_initialized=True)
                if isinstance(failure, asyncio.CancelledError):
                    with self.assertRaises(asyncio.CancelledError):
                        asyncio.run(capture(Pages(failure), key, source, channel, state, {}))
                else:
                    asyncio.run(capture(Pages(failure), key, source, channel, state, {}))
                with connection() as db:
                    job = db.execute("SELECT * FROM backfill_jobs WHERE channel=?", (key,)).fetchone()
                    self.assertEqual(json.loads(job["cursor"])["confirmed_queue"][0], [seed, 0])
                    self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs WHERE channel=?", (key,)).fetchone()[0], 1)
                    saved = json.loads(db.execute("SELECT data FROM channels WHERE id=?", (key,)).fetchone()[0])
                    self.assertIn("last_list", saved)
                    self.assertNotIn("last_complete_scan", saved)

                recovered = Pages()
                asyncio.run(backfill_step(recovered, job, channel))
                self.assertEqual(recovered.calls, [seed, next_url])
                with connection() as db:
                    self.assertIsNone(db.execute("SELECT 1 FROM backfill_jobs WHERE channel=?", (key,)).fetchone())
                    self.assertEqual(db.execute("SELECT count(*) FROM detail_jobs WHERE channel=?", (key,)).fetchone()[0], 1)
                    saved = json.loads(db.execute("SELECT data FROM channels WHERE id=?", (key,)).fetchone()[0])
                    self.assertEqual(saved["last_complete_scan"], job["upper_bound"])

    def test_latest_details_keep_two_slots_and_oldest_goes_first(self):
        key = "test:0"
        early = stamp(now() - timedelta(minutes=2))
        later = stamp(now() - timedelta(minutes=1))
        with connection() as db:
            enqueue(db, key, [notice(f"archive-{i}") for i in range(30)], early, 1)
            enqueue(db, key, [notice("reparse")], early, 2)
            first = ready_details(db, {key: None}, {})
            self.assertEqual([row["priority"] for _, row in first], [1, 2])
            active = {identifier: (None, row["priority"]) for identifier, row in first}
            enqueue(db, key, [notice("live-later")], later, 0)
            enqueue(db, key, [notice("live-earlier")], early, 0)
            selected = ready_details(db, {key: None}, active)
            self.assertEqual([row["url"].split("/")[-1] for _, row in selected], ["live-earlier", "live-later"])

    def test_attachment_is_deferred_and_can_make_new_notice_eligible(self):
        class AttachmentFetcher:
            calls = 0

            async def page(self, url):
                return """<article><h1>消防器材招标公告</h1><p>项目编号：A-004</p>
                <p>递交截止时间：2026年12月8日</p><a href="/采购.pdf">附件</a></article>""", url

            async def pdf(self, url):
                self.calls += 1
                return "采购单位：目标消防站\n预算金额：80万元\n递交截止时间：2026年12月8日 09:30"

        fetcher = AttachmentFetcher()
        source = dict(id="test", region="浙江")
        config = dict(FEISHU_WEBHOOK="", FEISHU_SECRET="", EVENT_WEBHOOK="", EVENT_SECRET="")
        with connection() as db:
            criteria = dict(storage.rule(db), buyer="目标消防站")
            db.execute("UPDATE rules SET data=?", (storage.encode(criteria),))
            enqueue(db, "test:0", [notice("deferred", buyer="", published=stamp())], stamp(), 0)
            job = db.execute("SELECT * FROM detail_jobs").fetchone()
        asyncio.run(process_detail(fetcher, job, source, {}, config))
        with connection() as db:
            item = json.loads(db.execute("SELECT data FROM projects").fetchone()[0])
            self.assertEqual(fetcher.calls, 0)
            self.assertIsNone(item["deadline"])
            self.assertEqual(item["evidence"]["deadline"]["date"], "2026-12-08")
            job = db.execute("SELECT * FROM detail_jobs").fetchone()
            self.assertEqual(job["priority"], 2)
        asyncio.run(process_detail(fetcher, job, source, {}, config))
        with connection() as db:
            item = json.loads(db.execute("SELECT data FROM projects").fetchone()[0])
            self.assertEqual(item["deadline"], "2026-12-08T09:30:00+08:00")
            self.assertEqual(item["budget"], 800000)
            self.assertEqual(item["buyer"], "目标消防站")
            self.assertEqual([r[0] for r in db.execute("SELECT kind FROM events")], ["新标讯"])
            self.assertIsNone(db.execute("SELECT 1 FROM detail_jobs").fetchone())


if __name__ == "__main__":
    unittest.main()
