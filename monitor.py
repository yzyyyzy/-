import argparse
import asyncio
import base64
import json
import logging
import os
import re
from collections import Counter, deque
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
from hmac import digest
from logging.handlers import RotatingFileHandler
from time import monotonic
from urllib.parse import urlsplit

import httpx

import coverage_audit as audit
import dated_scan
import fujian_session
from collector import (check_collection, Fetcher, FujianDetailUnavailable, check_attachments, detail_body,
                       needs_attachment_check, read_sources, scan_list, shanghai_notice_path)
from feishu_messages import (MAX_PAYLOAD_BYTES, fit_feishu_lines, has_business_change,
                             verification_confirmation_lines, verification_reminder_lines)
from notice_fields import merge_attachment
from source_validator import list_interval_minutes, CollectionPaused, ConfigurationError, DATED_PROCUREMENT, collection_guard, effective_enabled, iter_channels
import runtime_observation as observation
import storage
from storage import (REMINDER_HOLD_PREFIX, ROOT, connection, encode, ingest, now, reminder_delivery_state,
                     reminders, review_fujian_link, set_reminder_delivery_state, stamp)

LOG = logging.getLogger("monitor")
PARSER_REVISION = 3
HISTORY_LIMIT = 80
DETAIL_SLOTS = 4
BACKGROUND_SLOTS = 2
# One retrying task from a repeatedly failing source while unrelated work needs slots.
REPEATED_DETAIL_ATTEMPTS = 2
BACKGROUND_PHASES = ("history_body", "body_review", "attachment")
SHANGHAI_HISTORY = ("sh-cg-notice", "sh-cg-intention", "sh-gg-purchase")
REVIEW_CHANNELS = {"zj-cg-notice", "zj-gg-purchase", "sh-cg-notice", "sh-gg-purchase", "fj-gg-engineering"}
FEISHU_URL = re.compile(r"https://open\.(?:feishu\.cn|larksuite\.com)/open-apis/bot/v2/hook/[A-Za-z0-9-]+")


def settings():
    file = ROOT / ".env"
    result = {}
    if file.is_file():
        for line in file.read_text(encoding="utf-8-sig").splitlines():
            key, separator, value = line.partition("=")
            if separator and key.strip() in ("FEISHU_WEBHOOK", "FEISHU_SECRET", "EVENT_WEBHOOK", "EVENT_SECRET"):
                result[key.strip()] = value.strip()
    for key in ("FEISHU_WEBHOOK", "FEISHU_SECRET", "EVENT_WEBHOOK", "EVENT_SECRET"):
        result[key] = os.getenv(key, result.get(key, ""))
    return result


def targets(config):
    result = {}
    if FEISHU_URL.fullmatch(config["FEISHU_WEBHOOK"]) and config["FEISHU_SECRET"]:
        result["飞书"] = config["FEISHU_WEBHOOK"]
    if config["EVENT_WEBHOOK"].startswith("https://"):
        result["Webhook"] = config["EVENT_WEBHOOK"]
    return result


def feishu_setup_status(config):
    webhook = config["FEISHU_WEBHOOK"]
    if not webhook:
        return "请在本机 .env 中填写飞书群自定义机器人的 Webhook 地址。"
    if not FEISHU_URL.fullmatch(webhook):
        try:
            host = urlsplit(webhook).hostname
        except ValueError:
            host = None
        if host == "oapi.dingtalk.com":
            return "检测到钉钉机器人地址。请换成飞书群自定义机器人的 Webhook，并填写同一个飞书机器人的签名密钥。"
        return "Webhook 地址格式不符。请从飞书群的自定义机器人设置中重新复制完整地址。"
    if not config["FEISHU_SECRET"]:
        return "已识别飞书 Webhook，请补填该机器人的签名密钥。"
    return "已启用飞书"


def source_list():
    yield from iter_channels(read_sources())


def enabled_channels():
    try:
        return {key: (source, channel) for key, source, channel in source_list()
                if effective_enabled(source, channel)}
    except ConfigurationError as exc:
        LOG.error("来源配置无效，暂停采集：%s", exc)
        return {}


def fujian_channels():
    return {key: channel for key, (source, channel) in enabled_channels().items()
            if source["id"] == fujian_session.SOURCE and source.get("manual_verification")}


def states():
    channels = list(source_list())
    with connection() as db:
        db.execute("BEGIN")
        saved = {row["id"]: json.loads(row["data"]) for row in db.execute("SELECT * FROM channels")}
        counts = {row["channel"]: row for row in db.execute(
            """SELECT channel,count(*) total,sum(attempts>0) failures,sum(priority=1) history,
               sum(priority=0) live,sum(priority=2) review,
               min(CASE WHEN priority=0 THEN first_found END) oldest_live
               FROM detail_jobs GROUP BY channel""")}
        backfills = {row["channel"]: row for row in db.execute(
            """SELECT channel,count(*) total,min(lower_bound) oldest,max(upper_bound) newest,max(error) error,
               sum(coalesce(error,'') NOT IN ('','最新列表已入队，剩余范围待补采')) retrying,
               min(CASE WHEN silent=0 OR json_extract(cursor,'$.live_window')=1 THEN lower_bound END) oldest_live_gap
               FROM backfill_jobs GROUP BY channel""")}
        dated = {key: dated_scan.status(db, key, channel) for key, _, channel in channels
                 if dated_scan.enabled(key, channel)}
        verification = (fujian_session.verification_status(db, channels, "飞书" in targets(settings()))
                        if any(source["id"] == fujian_session.SOURCE and source.get("manual_verification")
                               for _, source, _ in channels) else None)
    live_gaps = {key: dated[key][1] if key in dated else row["oldest_live_gap"] for key, row in backfills.items()}
    return [dict(id=key, source=source["name"], name=channel["name"], url=channel["url"], enabled=effective_enabled(source, channel),
                 source_enabled=source.get("enabled", True), channel_enabled=channel.get("enabled", True),
                 effective_enabled=effective_enabled(source, channel),
                 disabled_reason=("来源组已停用" if not source.get("enabled", True) else
                                  "栏目已停用" if not channel.get("enabled", True) else None),
                 kind=channel.get("kind", "自动识别"), pending_details=counts[key]["total"] if key in counts else 0,
                 detail_failures=counts[key]["failures"] if key in counts else 0,
                 pending_history=counts[key]["history"] if key in counts else 0,
                 pending_live=counts[key]["live"] if key in counts else 0,
                 pending_review=counts[key]["review"] if key in counts else 0,
                 backfill_blocked=bool(key in backfills and key in counts and counts[key]["history"] >= HISTORY_LIMIT),
                 oldest_live_detail=counts[key]["oldest_live"] if key in counts else None,
                 coverage_through=min(datetime.fromisoformat(saved[key]["last_complete_scan"]),
                                      datetime.fromisoformat(live_gaps[key])).isoformat()
                 if saved.get(key, {}).get("last_complete_scan") and live_gaps.get(key)
                 else saved.get(key, {}).get("last_complete_scan"),
                 backfill=dict(backfills[key]) if key in backfills else None, **saved.get(key, {}),
                 **(dated[key][0] if key in dated else {}),
                 **({"verification": verification} if source["id"] == fujian_session.SOURCE else {}))
            for key, source, channel in channels]


def state_save(key, state):
    with connection() as db:
        write_state(db, key, state)


def write_state(db, key, state):
    db.execute("INSERT INTO channels VALUES(?,?) ON CONFLICT(id) DO UPDATE SET data=json_patch(channels.data,excluded.data)",
               (key, encode(state)))


def failure_type(error):
    message = str(error).lower()
    if "验证码" in message:
        return "captcha"
    if any(label in message for label in ("certificate", "err_cert_", "证书")):
        return "certificate"
    if "404" in message:
        return "pagination"
    return "temporary"


def enqueue(db, key, rows, first_found, priority, *, silent=False):
    for row in rows:
        if db.execute(
            "SELECT 1 FROM fujian_link_reviews WHERE url=? AND correct_url IS NOT NULL", (row["url"],)
        ).fetchone():
            continue
        if key == "sh-gg-purchase" and keep_shanghai_job(db, key, row, priority, first_found, silent):
            observation.record(key, observation.phase_for_detail(priority), "reused", db=db)
            continue
        old = db.execute("SELECT data FROM notices WHERE url=?", (row["url"],)).fetchone()
        waiting = db.execute("SELECT priority,data FROM detail_jobs WHERE channel=? AND url=?", (key, row["url"])).fetchone()
        job_priority = priority
        if old:
            previous = json.loads(old["data"])
            unchanged = same_release(row, previous)
            classify_live = (not silent and priority < 2 and previous.get("pending_first_notice") == "silent" and
                             row.get("published") and row["published"] == previous.get("published"))
            if not classify_live and unchanged:
                if (previous.get("parser_revision") == PARSER_REVISION and
                        previous.get("fetched_at", "") >= stamp(datetime.fromisoformat(first_found) - timedelta(hours=1))):
                    observation.record(key, observation.phase_for_detail(priority), "reused", db=db)
                    continue
                job_priority = 2
        data = dict(row, silent=silent)
        if waiting:
            queued = json.loads(waiting["data"])
            # Unchanged listings keep their retry timing and existing metadata.
            if same_release(row, queued):
                data = dict(queued if job_priority >= waiting["priority"] else row,
                            silent=silent and queued.get("silent", False))
                job_priority = min(job_priority, waiting["priority"])
                if data == queued and job_priority == waiting["priority"]:
                    observation.record(key, observation.phase_for_detail(job_priority), "reused", db=db)
                    continue
            elif not row.get("published") or (queued.get("published") or "") > row["published"]:
                continue
            else:
                db.execute("""UPDATE detail_jobs SET first_found=?,next_try=?,attempts=0,error=NULL
                              WHERE channel=? AND url=?""", (first_found, first_found, key, row["url"]))
        db.execute("""INSERT INTO detail_jobs(channel,url,data,priority,first_found,next_try)
                      VALUES(?,?,?,?,?,?) ON CONFLICT(channel,url) DO UPDATE SET
                      data=excluded.data,priority=excluded.priority""",
                   (key, row["url"], encode(data), job_priority, first_found, first_found))
        phase = observation.phase_for_detail(job_priority, bool(data.get("attachment_check")))
        observation.record(key, phase, "updated" if waiting else "created", db=db)
        if not waiting and row.get("published_precision") == "time":
            observation.latency(key, "publication_to_discovery", row.get("published"), first_found, db=db)


def keep_shanghai_job(db, key, row, priority, first_found, silent):
    parts = urlsplit(row["url"])
    if parts.hostname != "ljsca.shggzy.com" or not re.fullmatch(r"/jyxxzcgg/\d+", parts.path):
        return False
    canonical = f"{parts.scheme}://{parts.netloc}{shanghai_notice_path(parts.path)}"
    stored = db.execute("""SELECT data FROM notices WHERE source='sh-gg' AND url<>?
                           AND (url=? OR url GLOB ?) ORDER BY first_seen DESC LIMIT 1""",
                        (row["url"], canonical, canonical + "[?]*")).fetchone()
    if stored and same_release(row, json.loads(stored["data"])):
        return True
    task = db.execute("""SELECT url,data,priority,attempts FROM detail_jobs
                         WHERE channel=? AND url<>? AND (url=? OR url GLOB ?)
                         ORDER BY priority,first_found LIMIT 1""",
                      (key, row["url"], canonical, canonical + "[?]*")).fetchone()
    if not task or not same_release(row, json.loads(task["data"])):
        return False
    queued = json.loads(task["data"])
    if queued.get("attachment_check") or db.execute("SELECT 1 FROM detail_jobs WHERE channel=? AND url=?",
                                                   (key, row["url"])).fetchone():
        return True
    if task["attempts"]:
        db.execute("""UPDATE detail_jobs SET url=?,data=?,priority=?,next_try=?,attempts=0,error=NULL
                      WHERE channel=? AND url=?""",
                   (row["url"], encode(dict(row, silent=silent and queued.get("silent", False))),
                    min(priority, task["priority"]), first_found, key, task["url"]))
    elif priority < task["priority"] or (queued.get("silent") and not silent):
        db.execute("UPDATE detail_jobs SET priority=?,data=? WHERE channel=? AND url=?",
                   (min(priority, task["priority"]), encode(dict(queued, silent=silent and queued.get("silent", False))),
                    key, task["url"]))
    return True


def same_release(row, previous):
    published = row.get("published")
    earlier = previous.get("published") or ""
    return not published or earlier == published or (row.get("published_precision") == "date" and earlier[:10] == published[:10])


async def capture(fetcher, key, source, channel, state, config):
    if not effective_enabled(source, channel):
        return
    try:
        check_collection(fetcher)
        if dated_scan.enabled(key, channel):
            return await capture_dated(fetcher, key, source, channel, state)
    except CollectionPaused:
        return
    started = now()
    at = stamp(started)
    baseline = state.get("baseline", at)
    previous = state.get("last_list")
    cutoff = (datetime.fromisoformat(previous) - timedelta(minutes=20) if previous
              else datetime.fromisoformat(baseline) - timedelta(minutes=30))
    state_save(key, dict(baseline=baseline, last_attempt=at, status="采集中"))
    status = {"count": 0, "status": "正常", "error": "", "error_type": "", "failures": 0}
    delay = list_interval_minutes(source)
    seen = set()
    initial = not state.get("history_initialized")
    pristine = "baseline" not in state
    lower = stamp(cutoff)
    cursor = {"live_window": True}
    if channel.get("adapter") == "zj-trade":
        cursor["query_end"] = started.strftime("%Y-%m-%d %H:%M:%S")
    elif channel.get("adapter") in DATED_PROCUREMENT:
        cursor["query_end"] = at
    checkpoint = (key, lower, at)

    def discovered(rows):
        nonlocal initial
        check_collection(fetcher)
        fresh = [row for row in rows if row["url"] not in seen]
        with connection() as db:
            db.execute("BEGIN IMMEDIATE")
            enqueue(db, key, fresh, stamp(), 0, silent=pristine)
            if initial:
                history_from = stamp(datetime.fromisoformat(baseline) - timedelta(days=7))
                add_backfill(db, key, history_from, baseline, True)
                write_state(db, key, dict(history_initialized=True))
            exists = db.execute("SELECT 1 FROM backfill_jobs WHERE channel=? AND lower_bound=? AND upper_bound=?",
                                checkpoint).fetchone()
            db.execute("""INSERT INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
                VALUES(?,?,?,?,?,?) ON CONFLICT(channel,lower_bound,upper_bound) DO UPDATE SET
                cursor=excluded.cursor,next_try=excluded.next_try""",
                       (*checkpoint, pristine, encode(cursor), stamp(now() + timedelta(minutes=3))))
            if not exists or not cursor.get("blocked"):
                observation.record(key, "backfill", "page_checkpoint" if exists else "created", db=db)
            write_state(db, key, dict(last_list=stamp()))
        initial = False
        seen.update(row["url"] for row in fresh)

    complete = False
    session = getattr(fetcher, "fujian_session", None)
    needs_verification = False
    try:
        rows, incomplete = await scan_list(fetcher, channel, cutoff, page_limit=2, cursor=cursor, on_page=discovered)
        if not rows and not cursor.get("recognized"):
            raise ValueError(cursor.get("blocked") or "未识别公开公告列表")
        if any(row["url"] not in seen for row in rows) or not seen:
            discovered(rows)
        status.update(history_initialized=True, count=len(rows), error_type="")
        complete = not incomplete
        if incomplete:
            status.update(status="部分可用", error=cursor.get("blocked") or "最新列表已入队，剩余范围待补采")
        elif channel.get("national"):
            status.update(last_target_scan=at, target_status="发现目标地区公告" if rows else "暂无目标地区公告")
            if not rows:
                status["status"] = status["target_status"]
    except CollectionPaused:
        return
    except fujian_session.FujianCaptchaRequired as exc:
        needs_verification = True
        status.update(status="待人工验证", error=str(exc), error_type="captcha", count=len(seen))
    except Exception as exc:
        status.update(status="部分可用" if cursor.get("recognized") or seen else "不可用",
                      error=str(exc)[:320], count=len(seen))
    try:
        check_collection(fetcher)
    except CollectionPaused:
        return
    if needs_verification:
        delay = 60
    elif status["error"] and (cursor.get("blocked") or not status.get("history_initialized")):
        failures = state.get("failures", 0) + 1
        category = failure_type(status["error"])
        status.update(error_type=category, failures=failures)
        if category in ("captcha", "certificate"):
            status["status"] = "覆盖缺口"
        if category in ("captcha", "certificate"):
            delay = 60
        else:
            delay = min(2 ** min(failures - 1, 6), 60)
    if complete:
        status["last_complete_scan"] = at
    status["next_at"] = stamp(max(started + timedelta(minutes=delay), now() + timedelta(seconds=15)))
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        if needs_verification:
            if key not in session.channels:
                return
            session.challenged(db, key)
            db.execute("""INSERT OR IGNORE INTO backfill_jobs
                (channel,lower_bound,upper_bound,silent,cursor,next_try) VALUES(?,?,?,?,?,?)""",
                       (*checkpoint, pristine, encode(cursor), status["next_at"]))
        elif session and status.get("history_initialized") and (
                not channel.get("fujian_table") or "confirmed_page" in cursor or seen):
            fujian_session.latest_checked(db, key)
        if complete:
            count = db.execute("DELETE FROM backfill_jobs WHERE channel=? AND lower_bound=? AND upper_bound=?",
                               checkpoint).rowcount
            observation.record(key, "backfill", "completed", count, db=db)
        else:
            if not cursor.get("recognized"):
                add_backfill(db, key, lower, at, pristine)
            backfill_error = status["error"]
            if (channel.get("adapter") in DATED_PROCUREMENT or channel.get("stable_shanghai_id")) and not status["error_type"]:
                backfill_error = ""
            db.execute("""UPDATE backfill_jobs SET next_try=?,error=?
                WHERE channel=? AND lower_bound=? AND upper_bound=?""",
                       (status["next_at"] if status["error_type"] else stamp(), backfill_error, *checkpoint))
        write_state(db, key, status)
    LOG.info("%s %s %s (%s)", source["name"], channel["name"], status["status"], status["count"])


def add_backfill(db, key, lower, upper, silent):
    pending = db.execute("""SELECT id,lower_bound,upper_bound FROM backfill_jobs
        WHERE channel=? AND silent=? AND cursor='{}' AND lower_bound<=? AND upper_bound>=?
        ORDER BY id LIMIT 1""", (key, silent, upper, lower)).fetchone()
    if pending:
        # Merge overlapping ranges only before scanning has started.
        updated = db.execute("""UPDATE OR IGNORE backfill_jobs SET lower_bound=?,upper_bound=? WHERE id=?""",
                             (min(lower, pending["lower_bound"]), max(upper, pending["upper_bound"]), pending["id"]))
        if updated.rowcount:
            observation.record(key, "backfill", "merged", db=db)
            return
    inserted = db.execute("""INSERT OR IGNORE INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
                  VALUES(?,?,?,?,?,?)""", (key, lower, upper, silent, "{}", stamp()))
    observation.record(key, "backfill", "created", inserted.rowcount, db=db)


def close_dated_window(db, job):
    observation.record(job["channel"], "backfill", "completed", db=db)
    if job["silent"] and not json.loads(job["cursor"]).get("live_window"):
        return
    key, upper = job["channel"], job["upper_bound"]
    row = db.execute("SELECT data FROM channels WHERE id=?", (key,)).fetchone()
    state = json.loads(row["data"]) if row else {}
    update = dict(last_complete_scan=max(state.get("last_complete_scan", ""), upper))
    if upper == state.get("last_attempt") and state.get("status") == "部分可用":
        update.update(status="正常", error="", error_type="", failures=0)
    write_state(db, key, update)


async def advance_dated(fetcher, key, channel, day, **options):
    return await dated_scan.advance(fetcher, key, channel, day, enqueue=enqueue,
                                    on_close=close_dated_window, write_state=write_state, **options)


async def capture_dated(fetcher, key, source, channel, state):
    started = now()
    at = stamp(started)
    baseline = state.get("baseline", at)
    previous = state.get("last_list")
    lower = stamp(datetime.fromisoformat(previous or baseline) -
                  timedelta(minutes=20 if previous else 30))
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        write_state(db, key, dict(baseline=baseline, last_attempt=at, status="采集中"))
        inserted = db.execute("""INSERT OR IGNORE INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try)
            VALUES(?,?,?,?,?,?)""", (key, lower, at, "baseline" not in state, encode(dict(live_window=True)),
                                     stamp(started + timedelta(minutes=3))))
        observation.record(key, "backfill", "created", inserted.rowcount, db=db)
        job = db.execute("""SELECT * FROM backfill_jobs WHERE channel=? AND lower_bound=? AND upper_bound=?""",
                         (key, lower, at)).fetchone()
    identity = dated_scan.job_identity(job)
    dated_scan.LIVE_JOBS.add(identity)
    count = 0
    recognized = False
    error = ""
    retry = ""
    budget = 2
    try:
        for day in reversed(list(dated_scan.days(job))):
            through = min(datetime.fromisoformat(at), dated_scan.day_end(day))
            result, error, retry = await advance_dated(
                fetcher, key, channel, day, live_job=identity, refresh=True, through=through)
            check_collection(fetcher)
            budget -= 1
            if error:
                break
            page, found = result
            count += found
            recognized = True
            with connection() as db:
                if not state.get("history_initialized"):
                    history_from = stamp(datetime.fromisoformat(baseline) - timedelta(days=7))
                    add_backfill(db, key, history_from, baseline, True)
                    write_state(db, key, dict(history_initialized=True))
                    state = dict(state, history_initialized=True)
                still_pending = db.execute("""SELECT 1 FROM dated_job_days
                    WHERE job_id=? AND day=? AND fingerprint=? AND covered_until>=?""",
                    (job["id"], day.isoformat(), dated_scan.fingerprint(channel), dated_scan.format_bound(through))
                ).fetchone() is None and db.execute("""SELECT 1 FROM backfill_jobs
                    WHERE id=? AND channel=? AND lower_bound=? AND upper_bound=?""", identity).fetchone()
            if budget and page < 2 and still_pending and day.isoformat() == at[:10]:
                result, error, retry = await advance_dated(
                    fetcher, key, channel, day, live_job=identity, through=through)
                budget -= 1
                if result:
                    count += result[1]
            if not budget or error:
                break
    finally:
        dated_scan.LIVE_JOBS.discard(identity)
    delay = list_interval_minutes(source)
    failures = state.get("failures", 0) + 1 if error else 0
    category = failure_type(error) if error else ""
    if error and not recognized:
        delay = 60 if category in ("captcha", "certificate") else min(2 ** min(failures - 1, 6), 60)
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        pending = db.execute("""SELECT 1 FROM backfill_jobs
            WHERE id=? AND channel=? AND lower_bound=? AND upper_bound=?""", identity).fetchone()
        status = "部分可用" if pending and recognized else "不可用" if pending else "正常"
        if status == "不可用" and category in ("captcha", "certificate"):
            status = "覆盖缺口"
        if pending:
            db.execute("""UPDATE backfill_jobs SET next_try=?,error=?
                WHERE id=? AND channel=? AND lower_bound=? AND upper_bound=?""", (retry or stamp(), error, *identity))
        write_state(db, key, dict(count=count, status=status,
                                 error=error or ("最新列表已入队，剩余范围待补采" if pending else ""),
                                 error_type=category, failures=failures,
                                 next_at=stamp(max(started + timedelta(minutes=delay), now() + timedelta(seconds=15)))))
    LOG.info("%s %s %s (%s)", source["name"], channel["name"], status, count)


async def backfill_dated(fetcher, job, channel):
    key = job["channel"]
    identity = dated_scan.job_identity(job)
    with connection() as db:
        current = db.execute("""SELECT * FROM backfill_jobs
            WHERE id=? AND channel=? AND lower_bound=? AND upper_bound=?""", identity).fetchone()
        query_hash = dated_scan.fingerprint(channel)
        if current is None or not dated_scan.applicable_job(current, query_hash):
            return
        gap = dated_scan.first_uncovered(current, dated_scan.job_progress(
            db, job["id"], query_hash))
    if not gap:
        return
    _, error, retry = await advance_dated(fetcher, key, channel, gap[0].date(), through=gap[1])
    check_collection(fetcher)
    with connection() as db:
        db.execute("""UPDATE backfill_jobs SET next_try=?,error=?
            WHERE id=? AND channel=? AND lower_bound=? AND upper_bound=?""",
                   (retry or stamp(now() + timedelta(seconds=20)), error, *identity))


async def backfill_step(fetcher, job, channel):
    if not channel.get("enabled", True):
        return
    try:
        check_collection(fetcher)
        if dated_scan.enabled(job["channel"], channel):
            return await backfill_dated(fetcher, job, channel)
    except CollectionPaused:
        return
    cursor = json.loads(job["cursor"])
    cursor.pop("blocked", None)
    failures = cursor.pop("failures", 0)
    # Older cursors recorded only the next page. Recheck the prior page when
    # its index is known, or restart from the listing when only a URL remains.
    if "confirmed_queue" not in cursor:
        cursor.pop("queue", None)
    if "confirmed_page" not in cursor and cursor.get("page", 0):
        cursor["confirmed_page"] = cursor["page"] - 1
    lower = datetime.fromisoformat(job["lower_bound"])
    upper = datetime.fromisoformat(job["upper_bound"])
    interval = (job["id"], job["lower_bound"], job["upper_bound"])

    def discovered(rows):
        check_collection(fetcher)
        with connection() as db:
            db.execute("BEGIN IMMEDIATE")
            enqueue(db, job["channel"], rows, stamp(), 1, silent=bool(job["silent"]))
            db.execute("""UPDATE backfill_jobs SET cursor=? WHERE id=? AND lower_bound=? AND upper_bound=?""",
                       (encode(cursor), *interval))
            if not cursor.get("blocked"):
                observation.record(job["channel"], "backfill", "page_checkpoint", db=db)
            write_state(db, job["channel"], dict(last_backfill_list=stamp()))

    needs_verification = False
    try:
        rows, incomplete = await scan_list(fetcher, channel, lower, page_limit=1, cursor=cursor, until=upper,
                                           on_page=discovered)
        if not rows and not cursor.get("recognized") and not cursor.get("blocked"):
            raise ValueError("待补范围没有可识别列表")
        error = cursor.pop("blocked", "")
    except CollectionPaused:
        return
    except fujian_session.FujianCaptchaRequired as exc:
        rows, incomplete, error = [], True, str(exc)
        needs_verification = True
    except Exception as exc:
        rows, incomplete, error = [], True, str(exc)[:220]
    try:
        check_collection(fetcher)
    except CollectionPaused:
        return
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        if needs_verification:
            if job["channel"] not in fetcher.fujian_session.channels:
                return
            fetcher.fujian_session.challenged(db, job["channel"])
            write_state(db, job["channel"], dict(status="待人工验证", error=error, error_type="captcha"))
        enqueue(db, job["channel"], rows, stamp(), 1, silent=bool(job["silent"]))
        current = db.execute("SELECT lower_bound,upper_bound FROM backfill_jobs WHERE id=?", (job["id"],)).fetchone()
        if not current or tuple(current) != (job["lower_bound"], job["upper_bound"]):
            return
        if incomplete:
            if error:
                cursor["failures"] = failures + 1
            delay = (3600 if failure_type(error) in ("captcha", "certificate")
                     else min(60 * 2 ** min(failures, 6), 3600)) if error else 20
            db.execute("UPDATE backfill_jobs SET cursor=?,next_try=?,error=? WHERE id=?",
                       (encode(cursor), stamp(now() + timedelta(seconds=delay)), error, job["id"]))
            if error:
                observation.record(job["channel"], "backfill", failure_type(error), db=db)
        else:
            db.execute("DELETE FROM backfill_jobs WHERE id=?", (job["id"],))
            observation.record(job["channel"], "backfill", "completed", db=db)
            saved = db.execute("SELECT data FROM channels WHERE id=?", (job["channel"],)).fetchone()
            if saved and (not job["silent"] or cursor.get("live_window")):
                state = json.loads(saved["data"])
                upper = job["upper_bound"]
                update = dict(last_complete_scan=max(state.get("last_complete_scan", ""), upper))
                is_latest = upper == state.get("last_attempt") and state.get("status") == "部分可用"
                if (channel.get("adapter") in DATED_PROCUREMENT or channel.get("stable_shanghai_id")) and is_latest:
                    update.update(status="正常", error="", error_type="", failures=0)
                if channel.get("national") and upper >= state.get("last_target_scan", ""):
                    target_status = "发现目标地区公告" if rows or cursor.get("target_seen") else "暂无目标地区公告"
                    update.update(last_target_scan=upper, target_status=target_status)
                    if is_latest:
                        update.update(status="正常" if cursor.get("target_seen") or rows else target_status, error="", error_type="")
                write_state(db, job["channel"], update)


# Only concurrent requests share work. A subsequent visit always observes the source anew.
DETAIL_INFLIGHT = {}


async def share_detail_work(key, work, channel, phase):
    key = (asyncio.get_running_loop(), key)
    pending = DETAIL_INFLIGHT.get(key)
    if pending is not None:
        observation.record(channel, phase, "inflight_reused")
        try:
            return await asyncio.shield(pending)
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling() or not pending.cancelled():
                raise
            return await work()
    task = asyncio.create_task(work())
    DETAIL_INFLIGHT[key] = task
    try:
        return await task
    finally:
        DETAIL_INFLIGHT.pop(key, None)


async def fetch_detail_work(fetcher, row, source, channel, key, phase):
    trusted_listing = row.get("publication_authoritative") or dated_scan.enabled(key, channel)
    if (source["id"] == "fj-gg" or not trusted_listing or row.get("published_precision") != "time" or
            not row.get("published")):
        return await detail_body(fetcher, row, source, channel)
    # All parser inputs and rendering options must agree. Notification intent stays local.
    inputs = ("url", "title", "kind", "fixed_kind", "published", "published_precision",
              "publication_authoritative", "region", "buyer", "number", "silent")
    rendering = ("render", "render_detail", "detail_selector")
    context = ("body", PARSER_REVISION, source["id"], source.get("region"),
               tuple(row.get(field) for field in inputs), tuple(channel.get(field) for field in rendering))
    return deepcopy(await share_detail_work(context, lambda: detail_body(fetcher, row, source, channel), key, phase))


async def process_detail(fetcher, job, source, channel, config):
    if not effective_enabled(source, channel):
        return
    row = json.loads(job["data"])
    key = job["channel"]
    phase = observation.phase_for_detail(job["priority"], bool(row.get("attachment_check")))
    try:
        check_collection(fetcher)
        if row.get("attachment_check"):
            await process_attachments(fetcher, job, row, config)
            return
        detail_row = row
        if source["id"] == "fj-gg" and isinstance(job["attempts"], int):
            # An unverified route stays retryable; cross-list searches are less frequent.
            detail_row = dict(row, _fujian_recovery=job["attempts"] < 2 or job["attempts"] % 8 == 0)
        item = await fetch_detail_work(fetcher, detail_row, source, channel, key, phase)
        check_collection(fetcher)
        attachment_needed = needs_attachment_check(item)
        item.update(fetched_at=stamp(), parser_revision=PARSER_REVISION, list_first_seen=job["first_found"])
        with connection() as db:
            db.execute("BEGIN IMMEDIATE")
            queued = db.execute("SELECT data FROM detail_jobs WHERE channel=? AND url=?", (key, job["url"])).fetchone()
            if not queued or queued["data"] != job["data"]:
                return
            old = db.execute("SELECT data FROM notices WHERE url=?", (item["url"],)).fetchone()
            state_row = db.execute("SELECT data FROM channels WHERE id=?", (key,)).fetchone()
            state = json.loads(state_row["data"]) if state_row else {}
            if old:
                old_item = json.loads(old["data"])
                upgraded = old_item.get("parser_revision") != PARSER_REVISION
                item["list_first_seen"] = old_item.get("list_first_seen") or item["list_first_seen"]
                reuse_attachment_fields(item, old_item)
            else:
                upgraded = False
            published = item["published"]
            baseline = state.get("baseline", "")
            if item.get("published_precision") == "date":
                published, baseline = published[:10], baseline[:10]
            initial_history = not old and published < baseline
            item["ingested_at"] = stamp()
            replaced = item["url"] != job["url"]
            existing_bad = replaced and db.execute("SELECT 1 FROM notices WHERE url=?", (job["url"],)).fetchone()
            if source["id"] == "fj-gg":
                db.execute("DELETE FROM fujian_link_reviews WHERE url=? AND correct_url IS NULL", (item["url"],))
            silent = upgraded or row.get("silent", False) or initial_history or bool(existing_bad)
            first_intent = "silent" if silent else None
            if not silent and job["priority"] < 2 and published >= baseline:
                first_intent = "live"
            ingest(db, item, source["id"], silent, tuple(targets(config)), first_intent=first_intent)
            observation.record(key, phase, "completed", db=db)
            observation.latency(key, "discovery_to_body", job["first_found"], item["ingested_at"], db=db)
            if old:
                observation.record(key, phase, "parsed_key_fields_changed" if any(
                    old_item.get(field) != item.get(field) for field in ("budget", "buyer", "deadline")
                ) else "parsed_key_fields_unchanged", db=db)
                gains = sum(old_item.get(field) in (None, "") and item.get(field) not in (None, "")
                            for field in ("budget", "buyer", "deadline"))
                observation.record(key, phase, "key_fields_added", gains, db=db)
            attachment_pending = needs_attachment_check(item) and not item.get("attachment_checked_at")
            if dated_scan.enabled(key, channel):
                attachment_state = "not_needed" if not attachment_needed else "unknown"
                evidence = []
                if attachment_pending and not replaced:
                    attachment_state = "pending"
                elif attachment_needed and old and item.get("attachment_checked_at"):
                    previous = db.execute("""SELECT * FROM dated_notice_processing
                        WHERE channel=? AND url=? AND published=?""", (key, row["url"], row.get("published"))).fetchone()
                    if (previous and previous["fetched_at"] == old_item.get("fetched_at") and
                            previous["attachment_manifest"] == audit.attachment_manifest(item) and
                            previous["attachment_state"] in ("success", "partial", "failed")):
                        attachment_state = previous["attachment_state"]
                        evidence = json.loads(previous["attachment_evidence"])
                audit.processing(db, key, row, item, attachment_state, evidence)
            if existing_bad:
                review_fujian_link(db, job["url"], item["url"])
                return
            if replaced:
                db.execute("DELETE FROM detail_jobs WHERE channel=? AND url=?", (key, job["url"]))
                return
            if attachment_pending:
                check = dict(attachment_check=True, fetched_at=item["fetched_at"], published=item["published"],
                             silent=silent or (job["priority"] == 2 and bool(old)))
                db.execute("""UPDATE detail_jobs SET data=?,priority=2,attempts=0,error=NULL,next_try=?
                              WHERE channel=? AND url=?""", (encode(check), stamp(), key, job["url"]))
                observation.record(key, "attachment", "created", db=db)
            else:
                db.execute("DELETE FROM detail_jobs WHERE channel=? AND url=?", (key, job["url"]))
            db.execute("UPDATE channels SET data=json_patch(data,?) WHERE id=?",
                       (encode(dict(last_ingest=item["ingested_at"])), key))
    except CollectionPaused:
        return
    except Exception as exc:
        try:
            check_collection(fetcher)
        except CollectionPaused:
            return
        retry = min(45 * 2 ** min(job["attempts"], 7), 3600)
        with connection() as db:
            updated = db.execute("UPDATE detail_jobs SET attempts=attempts+1,next_try=?,error=? WHERE channel=? AND url=? AND data=?",
                       (stamp(now() + timedelta(seconds=retry)), str(exc)[:220], key, job["url"], job["data"]))
            failure = "body_unverified" if isinstance(exc, FujianDetailUnavailable) else failure_type(exc)
            observation.record(key, phase, failure, updated.rowcount, db=db)
            if isinstance(exc, FujianDetailUnavailable):
                observation.record(key, phase, f"fujian_{exc.reason}", updated.rowcount, db=db)


def reuse_attachment_fields(item, previous):
    if (not item.get("body_input_hash") or item["body_input_hash"] != previous.get("body_input_hash") or
            item.get("parser_revision") != previous.get("parser_revision") or
            not item.get("attachments") or item["attachments"] != previous.get("attachments") or
            not same_release(item, previous)):
        return
    checked = previous.get("attachment_checked_at", "")
    if checked < stamp(now() - timedelta(days=1)):
        return
    proofs = {key: proof for key, proof in previous.get("evidence", {}).items() if proof.get("origin") == "PDF 附件"}
    candidate = deepcopy(item)
    # Earlier attachment evidence can fill a gap, but cannot override fresh body evidence.
    merge_attachment(candidate, {"evidence": proofs, **{key: previous.get(key) for key in proofs}}, compare_dates=False)
    if not candidate.get("buyer") and previous.get("buyer_attachment"):
        candidate.update(buyer=previous.get("buyer"), buyer_attachment=previous["buyer_attachment"])
    if not needs_attachment_check(candidate):
        item.update(candidate, attachment_checked_at=checked)


async def process_attachments(fetcher, job, row, config):
    params = (job["channel"], job["url"], job["data"])
    with connection() as db:
        snapshot = db.execute("SELECT source,data FROM notices WHERE url=?", (job["url"],)).fetchone()
        item = json.loads(snapshot["data"]) if snapshot else {}
        if not snapshot or any(item.get(key) != row[key] for key in ("fetched_at", "published")):
            deleted = db.execute("DELETE FROM detail_jobs WHERE channel=? AND url=? AND data=?", params)
            observation.record(params[0], "attachment", "obsolete", deleted.rowcount, db=db)
            return
    before = {field: item.get(field) for field in ("budget", "buyer", "deadline")}

    async def read_attachments():
        candidate = deepcopy(item)
        evidence = []
        failures = await check_attachments(fetcher, candidate, evidence=evidence)
        return candidate, evidence, failures

    # Share only identical verified snapshots and the same notification intent.
    if item.get("body_input_hash") and item.get("parser_revision") == PARSER_REVISION:
        key = ("attachment", snapshot["source"], sha256(snapshot["data"].encode()).digest(), row["silent"])
        result, evidence, failures = await share_detail_work(key, read_attachments, params[0], "attachment")
        item = deepcopy(result)
    else:
        item, evidence, failures = await read_attachments()
    check_collection(fetcher)
    retry = bool(failures and needs_attachment_check(item) and job["attempts"] < 3)
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        current = db.execute("SELECT data FROM notices WHERE url=?", (job["url"],)).fetchone()
        waiting = db.execute("SELECT data FROM detail_jobs WHERE channel=? AND url=?", params[:2]).fetchone()
        if not waiting or waiting["data"] != job["data"]:
            return
        unchanged = bool(current and current["data"] == snapshot["data"])
        already_applied = False
        if current and not unchanged and item.get("body_input_hash"):
            saved = json.loads(current["data"])
            already_applied = bool(saved.pop("attachment_checked_at", None)) and saved == item
        if unchanged and not retry:
            item["attachment_checked_at"] = stamp()
        if unchanged:
            ingest(db, item, snapshot["source"], row["silent"], tuple(targets(config)), enrichment=True)
            gains = sum(value in (None, "") and item.get(field) not in (None, "")
                        for field, value in before.items())
            observation.record(params[0], "attachment", "key_fields_added", gains, db=db)
        if unchanged or already_applied:
            tracked = db.execute("""SELECT * FROM dated_notice_processing
                WHERE channel=? AND url=? AND fetched_at=? AND attachment_manifest=?""",
                                 (*params[:2], row["fetched_at"], audit.attachment_manifest(item))).fetchall()
            for outcome in tracked:
                merged = {entry["url"]: entry for entry in json.loads(outcome["attachment_evidence"])}
                for entry in evidence:
                    if merged.get(entry["url"], {}).get("result") != "readable":
                        merged[entry["url"]] = entry
                db.execute("""UPDATE dated_notice_processing SET attachment_state=?,attachment_evidence=?,updated_at=?
                    WHERE channel=? AND url=? AND published=?""", (
                    audit.attachment_outcome(list(merged.values()), retry), encode(list(merged.values())), stamp(),
                    *params[:2], outcome["published"]))
        if retry and unchanged:
            observation.record(params[0], "attachment", "retry", db=db)
            delay = 60 * 2 ** job["attempts"]
            db.execute("""UPDATE detail_jobs SET attempts=attempts+1,next_try=?,error=?
                          WHERE channel=? AND url=? AND data=?""",
                       (stamp(now() + timedelta(seconds=delay)), str(failures[0])[:220], *params))
        else:
            db.execute("DELETE FROM detail_jobs WHERE channel=? AND url=? AND data=?", params)
            observation.record(params[0], "attachment",
                               "completed" if unchanged or already_applied else "obsolete", db=db)


def delivery_error(exc):
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    if isinstance(exc, ValueError):
        return str(exc)
    return type(exc).__name__


async def send_feishu(client, url, config, lines):
    sent_at = str(int(now().timestamp()))
    signature = base64.b64encode(digest(f"{sent_at}\n{config['FEISHU_SECRET']}".encode(), b"", "sha256")).decode()
    payload = {"timestamp": sent_at, "sign": signature, "msg_type": "text", "content": {"text": "\n".join(lines)}}
    if len(encode(payload).encode()) > MAX_PAYLOAD_BYTES:
        raise ValueError("飞书消息超过允许大小")
    response = await client.post(url, json=payload)
    response.raise_for_status()
    payload = response.json()
    code = payload.get("code", payload.get("StatusCode"))
    if code != 0:
        raise ValueError(f"飞书业务状态 {code if type(code) is int else '未知'}")


async def send_verification_reminder(client, config, destinations, session):
    if not session or "飞书" not in destinations:
        return
    with connection() as db:
        item = session.active(db)
        if (not item or item["reminder_sent_at"] or item["reminder_next_try"] > stamp()
                or not session.can_remind(item["id"])):
            return
        info = fujian_session.verification_status(db, list(source_list()), True)
        if not info or info["id"] != item["id"] or not info["active"]:
            return
    menu = info["menu_name"] or info["trigger_name"]
    lines = verification_reminder_lines(menu, info["detected_at"], info["oldest_pending"])
    LOG.info("发送待验证提醒：验证 %s，尝试 %s", item["id"], item["reminder_attempts"] + 1)
    try:
        await send_feishu(client, destinations["飞书"], config, lines)
    except Exception as exc:
        error = delivery_error(exc)
    else:
        error = None
    with connection() as db:
        fujian_session.reminder_result(db, item, error)
    if error:
        LOG.warning("待验证提醒发送失败：验证 %s，%s", item["id"], error[:120])
    else:
        LOG.info("待验证提醒已送达：验证 %s", item["id"])


async def send_verification_confirmation(client, config, destinations, session):
    if not session or "飞书" not in destinations:
        return
    with connection() as db:
        item = db.execute("""SELECT c.*, v.channel, v.recovered_at
            FROM source_verification_confirmations c JOIN source_verifications v ON v.id=c.verification_id
            JOIN source_verification_manual_evidence m ON m.verification_id=c.verification_id
            WHERE c.sent_at IS NULL AND c.next_try<=? AND v.recovered_at IS NOT NULL
            ORDER BY c.next_try,c.verification_id LIMIT 1""", (stamp(),)).fetchone()
    if not item:
        return
    channel = session.channels.get(item["channel"], {})
    menu = channel["actions"][0]["text"] if channel.get("actions") else channel.get("name", "福建政采")
    lines = verification_confirmation_lines(menu, item["recovered_at"])
    try:
        await send_feishu(client, destinations["飞书"], config, lines)
    except Exception as exc:
        delay = min(30 * 2 ** min(item["attempts"], 7), 3600)
        with connection() as db:
            db.execute("""UPDATE source_verification_confirmations SET attempts=attempts+1,next_try=?,error=?
                WHERE verification_id=?""", (stamp(now() + timedelta(seconds=delay)), delivery_error(exc)[:120],
                                             item["verification_id"]))
    else:
        with connection() as db:
            db.execute("""UPDATE source_verification_confirmations SET attempts=attempts+1,sent_at=?,error=NULL
                WHERE verification_id=?""", (stamp(), item["verification_id"]))


async def send_verification_notifications(session):
    async with httpx.AsyncClient(timeout=10) as client:
        while True:
            session.notification_ready.clear()
            try:
                config = settings()
                destinations = targets(config)
            except Exception:
                LOG.exception("读取验证通知配置失败")
            else:
                for send in (send_verification_reminder, send_verification_confirmation):
                    try:
                        await send(client, config, destinations, session)
                    except Exception:
                        LOG.exception("验证通知检查失败：%s", send.__name__)
            try:
                await asyncio.wait_for(session.notification_ready.wait(), timeout=5)
            except TimeoutError:
                pass


async def send_due(config):
    destinations = targets(config)
    source_names = {}
    if "飞书" in destinations:
        try:
            source_names = {source["id"]: source["name"] for source in read_sources()}
        except ConfigurationError:
            LOG.warning("无法读取飞书消息来源名称，继续使用公告链接")
    with connection() as db:
        reminders(db, tuple(destinations))
        pending = []
        for row in db.execute("""SELECT d.*, e.kind, e.data, e.time AS event_time, n.source AS notice_source
                                 FROM deliveries d JOIN events e ON e.id=d.event_id
                                 LEFT JOIN notices n ON n.url=coalesce(nullif(json_extract(e.data,'$.source_url'),''),
                                                                      json_extract(e.data,'$.url'))
                                 WHERE d.sent IS NULL AND d.next_try<=? ORDER BY d.event_id""", (stamp(),)):
            if row["channel"] not in destinations:
                continue
            item = json.loads(row["data"])
            if row["channel"] == "飞书" and row["kind"] == "项目变更" and not has_business_change(item):
                continue
            pending.append((row, item))
            if len(pending) == 30:
                break
    async with httpx.AsyncClient(timeout=10) as client:
        for row, item in pending:
            channel = row["channel"]
            with connection() as db:
                invalid = db.execute("SELECT reason FROM fujian_link_reviews WHERE url=?",
                                     (item.get("source_url") or item.get("url"),)).fetchone()
                if invalid:
                    db.execute("UPDATE deliveries SET sent=?,error=? WHERE event_id=? AND channel=? AND sent IS NULL",
                               (stamp(), "已取消，" + invalid["reason"], row["event_id"], channel))
            if invalid:
                continue
            if row["kind"] == "截止预警":
                with connection() as db:
                    project = db.execute("""SELECT p.data,p.subscribed,d.* FROM projects p
                        JOIN events e ON e.project_id=p.id JOIN deliveries d ON d.event_id=e.id
                        WHERE e.id=? AND d.channel=? AND d.sent IS NULL""",
                                         (row["event_id"], channel)).fetchone()
                    if project is None:
                        continue
                    clock = now()
                    held = (project["error"] or "").startswith(REMINDER_HOLD_PREFIX)
                    state = reminder_delivery_state(json.loads(project["data"]), project["subscribed"],
                                                    item, clock, was_held=held)
                    set_reminder_delivery_state(db, project, item, state, clock)
                    if state != "send" or project["next_try"] > stamp(clock):
                        continue
            try:
                if channel == "飞书":
                    lines = fit_feishu_lines(row["kind"], item, source_name=source_names.get(row["notice_source"]),
                                             clock=now())
                    await send_feishu(client, destinations[channel], config, lines)
                else:
                    body = encode(dict(id=row["event_id"], kind=row["kind"], notice=item)).encode()
                    signature = digest(config["EVENT_SECRET"].encode(), body, sha256).hex()
                    response = await client.post(destinations[channel], content=body,
                                                 headers={"Content-Type": "application/json",
                                                          "X-Event-Id": str(row["event_id"]), "X-Signature": signature})
                    response.raise_for_status()
            except Exception as exc:
                error = delivery_error(exc)
                delay = min(30 * 2 ** min(row["attempts"], 7), 3600)
                with connection() as db:
                    db.execute("""UPDATE deliveries SET attempts=attempts+1, next_try=?, error=?
                               WHERE event_id=? AND channel=? AND sent IS NULL AND coalesce(error,'') NOT LIKE ?""",
                               (stamp(now() + timedelta(seconds=delay)), error[:120], row["event_id"], channel,
                                REMINDER_HOLD_PREFIX + "%"))
            else:
                with connection() as db:
                    received = stamp()
                    db.execute("UPDATE deliveries SET attempts=attempts+1, sent=?, error=NULL WHERE event_id=? AND channel=?",
                               (received, row["event_id"], channel))
                    observation.latency(channel, "event_to_receipt", row["event_time"], received, db=db)


async def poll(force=False):
    config = settings()
    state_by_key = {item["id"]: item for item in states()}
    groups = {}
    for key, source, channel in source_list():
        previous = {k: v for k, v in state_by_key[key].items()
                    if k not in ("id", "source", "name", "url", "enabled", "kind", "pending_details", "detail_failures", "backfill")}
        if effective_enabled(source, channel) and (force or previous.get("next_at", "") <= stamp()):
            groups.setdefault(source["id"], []).append((key, source, channel, previous))
    gate = asyncio.Semaphore(4)
    fujian = fujian_session.FujianSession({}, channel_provider=fujian_channels)

    async def run_group(entries):
        async with gate:
            for key, source, channel, state in entries:
                managed = source["id"] == fujian_session.SOURCE and source.get("manual_verification")
                if managed:
                    with connection() as db:
                        pending = fujian.pending(db)
                        if fujian.active(db) or (pending and pending["channel"] != key):
                            continue
                async with Fetcher(fujian if managed else None, key, guard=collection_guard(key)) as fetcher:
                    await capture(fetcher, key, source, channel, state, config)

    try:
        await asyncio.gather(*(run_group(group) for group in groups.values()))
    finally:
        await fujian.close()
    channels = enabled_channels()
    with connection() as db:
        work = db.execute("""WITH ranked AS (
            SELECT *,row_number() OVER (PARTITION BY channel ORDER BY next_try,url) rank
            FROM detail_jobs WHERE priority=0 AND next_try<=?
        ) SELECT * FROM ranked WHERE rank=1""", (stamp(),)).fetchall()

    async def checked(job):
        if job["channel"] not in channels:
            return
        source, channel = channels[job["channel"]]
        async with gate, Fetcher(guard=collection_guard(job["channel"])) as fetcher:
            await process_detail(fetcher, job, source, channel, config)

    await asyncio.gather(*(checked(job) for job in work))


async def schedule(fujian=None, *, on_tick=None):
    active = {}
    gate = asyncio.Semaphore(6)
    source_gates = {}

    async def run(key, source, channel, state):
        source_gate = source_gates.setdefault(source["id"], asyncio.Semaphore(2))
        if fujian and source["id"] == fujian_session.SOURCE and source.get("manual_verification"):
            async with fujian.lock:
                with connection() as db:
                    if fujian.active(db):
                        return
                async with gate, Fetcher(fujian, key, guard=collection_guard(key)) as fetcher:
                    if fujian.scan_after_window_close:
                        LOG.info("福建政采会话启动或关窗后立即检查：%s", key)
                        fujian.scan_after_window_close = False
                    await capture(fetcher, key, source, channel, state, settings())
        else:
            async with source_gate, gate, Fetcher(guard=collection_guard(key)) as fetcher:
                await capture(fetcher, key, source, channel, state, settings())

    try:
        while True:
            for key, task in list(active.items()):
                if task.done():
                    active.pop(key)
                    if exc := task.exception():
                        LOG.error("栏目调度失败 %s: %s", key, exc)
            with connection() as db:
                saved = {row["id"]: json.loads(row["data"]) for row in db.execute("SELECT * FROM channels")}
                waiting = fujian and fujian.active(db)
                resume = fujian and fujian.pending(db)
            for key, (source, channel) in enabled_channels().items():
                state = saved.get(key, {})
                managed = fujian and source["id"] == fujian_session.SOURCE and source.get("manual_verification")
                if managed and (
                        waiting or fujian.lock.locked() or (resume and key != resume["channel"]) or
                        any(other in fujian.channels for other in active)):
                    continue
                if key not in active and ((managed and fujian.scan_after_window_close)
                                          or state.get("next_at", "") <= stamp()):
                    observation.record(key, "latest", "started")
                    active[key] = asyncio.create_task(run(key, source, channel, state))
            if on_tick:
                on_tick()
            observation.scheduler("latest", {key: True for key in active}, 15)
            observation.flush(storage.DB)
            await asyncio.sleep(15)
    finally:
        for task in active.values():
            task.cancel()
        await asyncio.gather(*active.values(), return_exceptions=True)


def enqueue_existing(db, channels):
    for key, (source, channel) in channels.items():
        if key not in REVIEW_CHANNELS:
            continue
        rows = db.execute("""SELECT n.data FROM notices n JOIN projects p ON p.id=n.project_id
            WHERE n.source=? AND p.subscribed=1 AND coalesce(json_extract(n.data,'$.parser_revision'),0) < ?
            AND NOT EXISTS(SELECT 1 FROM detail_jobs j WHERE j.channel=? AND j.url=n.url)
            ORDER BY n.first_seen DESC LIMIT 12""", (source["id"], PARSER_REVISION, key)).fetchall()
        enqueue(db, key, [json.loads(row["data"]) for row in rows], stamp(), 2, silent=True)


async def schedule_details():
    active = {}
    draining = set()
    active_jobs = {}
    turn = 0
    try:
        while True:
            channels = enabled_channels()
            for key, (task, _) in list(active.items()):
                if task.done():
                    active.pop(key)
                    active_jobs.pop(key)
                    if not task.cancelled() and (exc := task.exception()):
                        LOG.error("详情任务异常 %s: %s", key[0], exc)
            with connection() as db:
                jobs = ready_details(db, channels, active, draining, turn=turn,
                                     active_retries=Counter(source_id for source_id, retrying
                                                            in active_jobs.values() if retrying))
            config = settings()
            for key, job in jobs:
                source, channel = channels[job["channel"]]
                phase = observation.phase_for_detail(job["priority"], bool(json.loads(job["data"]).get("attachment_check")))
                retrying = job["attempts"] >= REPEATED_DETAIL_ATTEMPTS
                observation.record(key[0], phase, "started")
                observation.record(source["id"], phase, "repeat_failure_started" if retrying else "ordinary_started")
                observation.latency(key[0], phase + "_due_to_dispatch",
                                    max(job["next_try"], job["first_found"]), stamp())
                if phase in BACKGROUND_PHASES:
                    turn = (BACKGROUND_PHASES.index(phase) + 1) % len(BACKGROUND_PHASES)
                active[key] = asyncio.create_task(run_detail_job(job, source, channel, config)), job["priority"]
                started = monotonic()
                active[key][0].add_done_callback(
                    lambda task, source_id=source["id"], phase=phase, started=started:
                    observation.record(source_id, phase, "slot_milliseconds", round((monotonic() - started) * 1000)))
                active_jobs[key] = source["id"], retrying
            observation.scheduler("details", {key: priority for key, (_, priority) in active.items()}, 3)
            await asyncio.sleep(3)
    finally:
        tasks = [task for task, _ in active.values()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def ready_details(db, channels, active, draining=None, *, turn=0, active_retries=None):
    slots = DETAIL_SLOTS - len(active)
    if slots <= 0 or not channels:
        return []
    background = BACKGROUND_SLOTS - sum(priority > 0 for _, priority in active.values())
    placeholders = ",".join("?" for _ in channels)
    jobs = db.execute(f"""SELECT channel,url,priority,attempts,first_found,next_try,
                          coalesce(json_extract(data,'$.attachment_check'),0) attachment
                          FROM detail_jobs WHERE next_try<=? AND channel IN ({placeholders})
                          AND (? > 0 OR priority=0) ORDER BY priority,first_found,next_try,url,channel""",
                      (stamp(), *channels, background))
    ready = [job for job in jobs if (job["channel"], job["url"]) not in active]
    retries = Counter(active_retries or {})
    selected = []
    limited = set()

    def source_id(job):
        entry = channels[job["channel"]]
        return entry[0]["id"] if entry else job["channel"]

    sources = {source_id(job) for job in ready}

    def take(job):
        nonlocal background
        if len(selected) == slots or (job["priority"] > 0 and background <= 0):
            return False
        repeated = job["attempts"] >= REPEATED_DETAIL_ATTEMPTS
        source = source_id(job)
        if repeated and retries[source] and len(sources) > 1:
            limited.add((source, observation.phase_for_detail(job["priority"], job["attachment"])))
            return False
        selected.append((job["channel"], job["url"]))
        background -= job["priority"] > 0
        retries[source] += repeated
        return True

    # A retry keeps its notification priority; only its execution opportunity moves behind fresh work.
    aged = stamp(now() - timedelta(minutes=5))
    waiting_background = any(job["priority"] and max(job["first_found"], job["next_try"]) <= aged
                             for job in ready)
    # Keep one opportunity for overdue background work while retaining capacity for new notices.
    fresh_slots = slots - int(background == BACKGROUND_SLOTS and waiting_background)
    for job in ready:
        if len(selected) == fresh_slots:
            break
        if not job["priority"] and job["attempts"] < REPEATED_DETAIL_ATTEMPTS:
            take(job)
    groups = {phase: deque() for phase in BACKGROUND_PHASES}
    for job in ready:
        if job["priority"]:
            groups[observation.phase_for_detail(job["priority"], job["attachment"])].append(job)
    if draining is not None:
        counts = dict(db.execute("""SELECT channel,count(*) FROM detail_jobs WHERE priority=1
                    AND channel IN (?,?,?) GROUP BY channel""", SHANGHAI_HISTORY))
        draining.intersection_update(key for key in channels if counts.get(key, 0) >= 60)
        draining.update(key for key in channels if counts.get(key, 0) >= HISTORY_LIMIT)
        if background and draining and not any(key[0] in draining and priority == 1
                                               for key, (_, priority) in active.items()):
            history = groups["history_body"]
            for index, job in enumerate(history):
                if job["channel"] in draining and take(job):
                    del history[index]
                    break
    while background > 0 and len(selected) < slots:
        for offset in range(len(BACKGROUND_PHASES)):
            index = (turn + offset) % len(BACKGROUND_PHASES)
            group = groups[BACKGROUND_PHASES[index]]
            if any(take(group.popleft()) for _ in range(len(group))):
                turn = (index + 1) % len(BACKGROUND_PHASES)
                break
        else:
            break
    for job in ready:
        if not job["priority"] and (job["attempts"] >= REPEATED_DETAIL_ATTEMPTS or
                                    (len(selected) < slots and (job["channel"], job["url"]) not in selected)):
            take(job)
    # When an unrelated job was ready, leave spare capacity for its next dispatch.
    for source, phase in limited:
        observation.record(source, phase, "contention_limit")
    for phase, candidates in groups.items():
        if candidates:
            reason = "background_limit" if background <= 0 else "global_limit"
            for source in {source_id(job) for job in candidates}:
                observation.record(source, phase, reason)
    return [(key, db.execute("SELECT * FROM detail_jobs WHERE channel=? AND url=?", key).fetchone()) for key in selected]


async def run_detail_job(job, source, channel, config):
    async with Fetcher(guard=collection_guard(job["channel"])) as fetcher:
        await process_detail(fetcher, job, source, channel, config)


def choose_backfill(jobs, channels, active, live_channels, ordinary_turns, history_turns):
    available = [job for job in jobs if job["channel"] in channels and
                 channels[job["channel"]][0]["id"] not in active and
                 (not json.loads(job["cursor"]).get("coverage_repair") or
                  (dated_scan.enabled(job["channel"], channels[job["channel"]][1]) and
                   dated_scan.applicable_job(job, dated_scan.fingerprint(channels[job["channel"]][1]))))]
    if not available:
        return None, False
    history = {}
    for job in available:
        key = job["channel"]
        if (key not in live_channels and dated_scan.enabled(key, channels[key][1]) and job["silent"]
                and not json.loads(job["cursor"]).get("live_window")
                and (datetime.fromisoformat(job["upper_bound"]) -
                     datetime.fromisoformat(job["lower_bound"])) >= timedelta(days=7)):
            history.setdefault(key, job)
    if history and ordinary_turns >= 3:
        key = min(history, key=lambda channel: (history_turns.get(channel, 0), channel))
        return history[key], True
    first = available[0]
    return first, history.get(first["channel"]) is first


async def schedule_backfill(fujian=None):
    active = {}
    active_ids = {}
    ordinary_turns = 0
    dispatches = 0
    history_turns = {}

    async def run(job, source, channel):
        key = job["channel"]
        if fujian and source["id"] == fujian_session.SOURCE and source.get("manual_verification"):
            async with fujian.lock:
                with connection() as db:
                    if fujian.active(db) or fujian.pending(db):
                        return
                async with Fetcher(fujian, key, refresh_listing=False, guard=collection_guard(key)) as fetcher:
                    await backfill_step(fetcher, job, channel)
        else:
            async with Fetcher(guard=collection_guard(key)) as fetcher:
                await backfill_step(fetcher, job, channel)

    try:
        while True:
            for source_id, task in list(active.items()):
                if task.done():
                    active.pop(source_id)
                    active_ids.pop(source_id)
                    if not task.cancelled() and (exc := task.exception()):
                        LOG.error("补采任务异常 %s: %s", source_id, exc)
            channels = enabled_channels()
            with connection() as db:
                enqueue_existing(db, channels)
                jobs = db.execute("""SELECT * FROM backfill_jobs WHERE next_try<=? AND
                    (SELECT count(*) FROM detail_jobs d WHERE d.channel=backfill_jobs.channel AND d.priority=1)<?
                    ORDER BY next_try,id""", (stamp(), HISTORY_LIMIT)).fetchall()
                live_channels = due_live_channels(db, stamp())
                if fujian and (fujian.lock.locked() or fujian.active(db) or fujian.pending(db)):
                    channels = {key: pair for key, pair in channels.items() if pair[0]["id"] != fujian_session.SOURCE}
            while len(active) < 2:
                job, historical = choose_backfill(jobs, channels, active, live_channels, ordinary_turns, history_turns)
                if job is None:
                    break
                source, channel = channels[job["channel"]]
                dispatches += 1
                ordinary_turns = 0 if historical else min(ordinary_turns + 1, 3)
                if historical:
                    history_turns[job["channel"]] = dispatches
                active[source["id"]] = asyncio.create_task(run(job, source, channel))
                active_ids[source["id"]] = job["id"]
                observation.record(job["channel"], "backfill", "started")
            observation.scheduler("backfill", active_ids, 12)
            await asyncio.sleep(12)
    finally:
        for task in active.values():
            task.cancel()
        await asyncio.gather(*active.values(), return_exceptions=True)


def due_live_channels(db, at):
    return {row[0] for row in db.execute(
        "SELECT DISTINCT channel FROM detail_jobs WHERE priority=0 AND next_try<=?", (at,))}


async def loop(action, interval):
    while True:
        try:
            await action()
        except Exception:
            LOG.exception("后台任务异常")
        await asyncio.sleep(interval)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--service-log", action="store_true")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    os.environ.setdefault("PLAYWRIGHT_BROWSERS_PATH", str(ROOT / ".browser"))
    if args.service_log:
        handler = RotatingFileHandler(ROOT / "data" / "service.log", maxBytes=2_000_000,
                                      backupCount=3, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logging.getLogger().addHandler(handler)
    if args.once:
        from instance_lock import CollectionLockError, collection_instance
        from migrate_channel_ids import initialize_runtime
        try:
            with collection_instance():
                initialize_runtime()
                await poll(force=True)
        except CollectionLockError as exc:
            parser.exit(1, f"{exc}\n")
        return
    import uvicorn
    from webapp import app
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=args.port, log_config=None))
    await server.serve()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(main())
