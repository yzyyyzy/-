"""Small in-process counters and read-only queue snapshots."""

import json
import logging
import threading
import time
from collections import Counter
from datetime import datetime

LOCK = threading.Lock()
COUNTERS = Counter()
PENDING = {}
SCHEDULERS = {}
LAST_FLUSH = time.monotonic()
LAST_CPU = time.process_time()
LAST_ROLLUP = None
INTERVAL = 300


def record(channel, phase, action, count=1, *, db=None):
    if not count:
        return
    with LOCK:
        ledger = COUNTERS if db is None else PENDING.get(db)
        if ledger is not None:
            ledger[channel, phase, action] += count


def transaction_started(db):
    with LOCK:
        PENDING[db] = Counter()


def transaction_finished(db, committed):
    with LOCK:
        metrics = PENDING.pop(db, ())
        if committed:
            COUNTERS.update(metrics)


def latency(channel, phase, started, ended, *, db=None):
    if not started or not ended:
        return
    try:
        seconds = (datetime.fromisoformat(ended) - datetime.fromisoformat(started)).total_seconds()
    except (TypeError, ValueError):
        return
    if seconds < 0:
        return
    limit = next((bound for bound in (5, 30, 60, 120, 300, 900, 3600) if seconds <= bound), None)
    record(channel, phase, f"bucket_le_{limit}s" if limit is not None else "bucket_over_3600s", db=db)


def scheduler(phase, activity, expected):
    moment = time.monotonic()
    with LOCK:
        previous, _, _ = SCHEDULERS.get(phase, (moment, {}, expected))
        gap = moment - previous - expected
        if gap >= 1:
            COUNTERS["@service", phase, "tick_lag_ge_1s"] += 1
        SCHEDULERS[phase] = (moment, dict(activity), expected)


def activities():
    moment = time.monotonic()
    with LOCK:
        return {k: dict(active) for k, (seen, active, step) in SCHEDULERS.items()
                if moment - seen <= step * 3}


def rows(counter):
    return [dict(channel=key, phase=phase, action=action, count=count)
            for (key, phase, action), count in sorted(counter.items())]


def flush(database, moment=None):
    """Log a rollup from the existing latest scheduling loop, without another task."""
    global LAST_FLUSH, LAST_CPU, LAST_ROLLUP
    moment = time.monotonic() if moment is None else moment
    cpu = time.process_time()
    with LOCK:
        elapsed = moment - LAST_FLUSH
        if elapsed < INTERVAL:
            return
        rollup = dict(seconds=round(elapsed), process_cpu_seconds=round(cpu - LAST_CPU, 2),
                      counts=rows(COUNTERS))
        COUNTERS.clear()
        for label, path in (("database_bytes", database), ("wal_bytes", database.with_name(database.name + "-wal"))):
            try:
                rollup[label] = path.stat().st_size
            except OSError:
                rollup[label] = None
        LAST_FLUSH, LAST_CPU, LAST_ROLLUP = moment, cpu, rollup
    logging.getLogger("monitor").info("运行观测 %s", json.dumps(rollup, ensure_ascii=False, separators=(",", ":")))


def phase_for_detail(priority, attachment=False):
    if attachment:
        return "attachment"
    return "latest_body" if priority == 0 else "history_body" if priority == 1 else "body_review"


def queue_state(*, enabled, verification, due, running=False, restriction=None):
    if not enabled:
        return "paused"
    if verification:
        return "verification"
    if running:
        return "running"
    if not due:
        return "backoff"
    return restriction or "ready"


def failure_category(error):
    message = (error or "").lower()
    if not message:
        return None
    for label, phrases in (
        ("verification", ("验证码",)), ("certificate", ("certificate", "err_cert_", "证书")),
        ("body_unverified", ("有效公告正文", "正文框架", "正文未加载")),
        ("pagination", ("分页", "锚点", "末页", "404")),
        ("timeout", ("timeout", "超时")),
    ):
        if any(phrase in message for phrase in phrases):
            return label
    return "other"


def readonly_snapshot(db, entries, clock, verification, history_limit):
    config = {key: (source["id"], enabled) for key, source, enabled in entries}
    active = activities()
    detail = active.get("details")
    backfill = active.get("backfill")
    counts = {}
    threshold = dict(db.execute("SELECT channel,count(*) FROM detail_jobs WHERE priority=1 GROUP BY channel"))
    instant = clock.isoformat(timespec="seconds")

    def observe(key, phase, state, oldest, error, repeated=False, evidence=None):
        group = counts.setdefault((key, phase), dict(states=Counter(), failure_categories=Counter(),
                                                    work_evidence=Counter(), oldest=None, repeated=0))
        group["states"][state] += 1
        if oldest and (group["oldest"] is None or oldest < group["oldest"]):
            group["oldest"] = oldest
        if label := failure_category(error):
            group["failure_categories"][label] += 1
        if evidence:
            group["work_evidence"][evidence] += 1
        group["repeated"] += repeated

    for job in db.execute("""SELECT j.channel,j.url,j.priority,j.next_try,j.attempts,j.first_found,j.error,
        coalesce(json_extract(j.data,'$.attachment_check'),0) attachment,
        CASE WHEN json_extract(j.data,'$.attachment_check')=1 THEN
                 CASE WHEN n.url IS NULL
                        OR json_extract(j.data,'$.fetched_at') IS NOT json_extract(n.data,'$.fetched_at')
                        OR json_extract(j.data,'$.published') IS NOT json_extract(n.data,'$.published')
                      THEN 'obsolete_attachment'
                      WHEN json_extract(n.data,'$.budget') IS NULL
                        OR coalesce(json_extract(n.data,'$.buyer'),'')=''
                        OR coalesce(json_extract(n.data,'$.deadline'),'')=''
                      THEN 'body_saved_key_fields_pending'
                      ELSE 'body_saved_key_fields_present' END
             WHEN n.url IS NULL THEN 'body_not_verified'
             WHEN json_extract(j.data,'$.published') IS NOT json_extract(n.data,'$.published')
             THEN 'queued_release_not_verified'
             ELSE 'body_saved_review'
        END AS work_evidence
        FROM detail_jobs j LEFT JOIN notices n ON n.url=j.url"""):
        key = job["channel"]
        _, enabled = config.get(key, (None, False))
        phase = phase_for_detail(job["priority"], job["attachment"])
        restriction = None
        if detail is not None:
            if len(detail) >= 4:
                restriction = "global_slots"
            elif job["priority"] and sum(value > 0 for value in detail.values()) >= 2:
                restriction = "background_slots"
        state = queue_state(enabled=enabled, verification=False, due=job["next_try"] <= instant,
                            running=(key, job["url"]) in (detail or {}), restriction=restriction)
        observe(key, phase, state, job["first_found"], job["error"], job["attempts"] >= 2, job["work_evidence"])
    for job in db.execute("SELECT id,channel,lower_bound,next_try,cursor,error FROM backfill_jobs"):
        key = job["channel"]
        source, enabled = config.get(key, (None, False))
        state = backfill_state(job, source, enabled, verification, threshold, backfill, instant, history_limit)
        observe(key, "backfill", state, job["lower_bound"], job["error"],
                json.loads(job["cursor"]).get("failures", 0) >= 2)
    for item in counts.values():
        oldest = datetime.fromisoformat(item["oldest"]) if item["oldest"] else None
        item["oldest_seconds"] = max(0, int((clock - oldest).total_seconds())) if oldest else None
    with LOCK:
        counters, last = rows(COUNTERS), LAST_ROLLUP
    return dict(as_of=instant, schedulers_observed=sorted(active), since_rollup=counters, last_rollup=last,
                queues=[dict(channel=key, phase=phase, oldest_basis="lower_bound" if phase == "backfill" else "first_found",
                             **item) for (key, phase), item in sorted(counts.items())],
                delivery_end_to_end="需要独立官网可见观测及用户客户端实收时间；回执另计")


def backfill_state(job, source, enabled, verification, threshold, active, instant, history_limit):
    restriction = None
    if threshold.get(job["channel"], 0) >= history_limit:
        restriction = "history_threshold"
    elif active is not None and source in active:
        restriction = "same_source"
    elif active is not None and len(active) >= 2:
        restriction = "global_slots"
    return queue_state(enabled=enabled, verification=verification and source == "fj-cg",
                       due=job["next_try"] <= instant, running=job["id"] in (active or {}).values(),
                       restriction=restriction)
