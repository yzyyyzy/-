"""Read-only projection of list evidence, outstanding work and runtime diagnostics."""

import json
import re
from collections import Counter
from datetime import datetime, timedelta

import dated_scan as scan
import fujian_session
import runtime_observation as observation
from source_validator import effective_enabled, list_interval_minutes
from storage import stamp

QUEUE_AGE = timedelta(hours=24)
PROGRESS_GRACE = timedelta(hours=1)
REPEAT_MINIMUM = 2
JOB_PAGE_SIZE = 20


def time_value(value):
    return datetime.fromisoformat(value) if value else None


def span(value):
    return scan.covered_range(value)


def coverage_capability(key, source, channel):
    if scan.enabled(key, channel):
        return dict(path="共享日期查询", reason="按查询指纹验证可信末页或有效空列表", supported=True)
    if source["id"] == fujian_session.SOURCE and source.get("manual_verification"):
        path, reason = "福建人工会话", "需要可复核的查询范围、结果边界和跨页证据"
    elif channel.get("adapter") == "zj-trade":
        path, reason = "结构化查询", "已请求时间范围和总数，缺少日期范围及跨页总数、稳定锚点的完整性证据"
    elif channel.get("adapter") == "xm-purchase":
        path, reason = "结构化查询", "已有页码和总数，缺少日期约束或经跨页验证的时间下界"
    else:
        path = "HTML 分页"
        reason = {
            "fj-gg": "缺少跨页时间下界、可信末页或有效空结果的留证",
            "fj-yjt": "仅限本部门公开采购，缺少日期级分页完成证据",
            "fj-zjt": "仅限本部门公开采购意向，缺少日期级分页完成证据",
        }.get(source["id"], "缺少可复核的分页终点、有效空结果或跨页时间下界")
    return dict(path=path, reason=reason, supported=False)


def day_jobs(db, key, day, start, end, fingerprint):
    jobs = []
    for row in db.execute("""SELECT j.id,j.lower_bound,j.upper_bound,j.silent,j.cursor,j.next_try,j.error,
            d.covered_until,d.applied_page,d.generation
        FROM backfill_jobs j LEFT JOIN dated_job_days d
            ON d.job_id=j.id AND d.day=? AND d.fingerprint=?
        WHERE j.channel=? AND j.upper_bound>=? AND j.lower_bound<?
        ORDER BY j.lower_bound,j.id""",
        (day.isoformat(), fingerprint, key, stamp(start)[:19],
         stamp(scan.day_start(day + timedelta(days=1)))[:19])):
        if not scan.applicable_job(row, fingerprint):
            continue
        lower, upper = scan.window(row)
        left, right = max(lower, start), min(upper + scan.TICK, end)
        if row["covered_until"]:
            left = max(left, time_value(row["covered_until"]) + scan.TICK)
        if left >= right:
            continue
        cursor = json.loads(row["cursor"])
        jobs.append(dict(id=row["id"], overlap=scan.interval(left, right), silent=bool(row["silent"]),
                         live=not row["silent"] or bool(cursor.get("live_window")),
                         next_try=row["next_try"], error=row["error"],
                         generation=row["generation"], covered_until=row["covered_until"],
                         confirmed_page=row["applied_page"] if fingerprint else cursor.get("confirmed_page")))
    return jobs


def day_timeline(start, end, valid, invalid, jobs):
    confirmed, gaps = scan.coverage_intervals(valid, start, end)
    timeline = [dict(item, state="confirmed") for item in confirmed]
    first, last = (confirmed[0]["start"], confirmed[-1]["end"]) if confirmed else ("", "")
    for gap in gaps:
        left, right = span(gap)
        segments = [(max(a, left), min(b, right), item) for item in
                    [*invalid, *(dict(job["overlap"], job_id=job["id"]) for job in jobs)]
                    for a, b in [span(item)] if max(a, left) < min(b, right)]
        edges = sorted({left, right, *(edge for a, b, _ in segments for edge in (a, b))})
        for a, b in zip(edges, edges[1:]):
            entry = scan.interval(a, b)
            related = [item for x, y, item in segments if x <= a and b <= y]
            review = [item for item in related if "generation" in item]
            ids = [item["job_id"] for item in related if "job_id" in item]
            known = bool(related) or first <= entry["start"] < entry["end"] <= last
            timeline.append(dict(entry, state="review" if review else "pending" if ids else
                                 "gap" if known else "unknown", evidence=review, job_ids=ids))
    return sorted(timeline, key=lambda item: item["start"])


def shadow_day(db, view, jobs, invalid, now, history_limit):
    """Compare current evidence with existing execution windows without writing either."""
    start, end = span(view["target"])

    def union(ranges):
        merged, _ = scan.coverage_intervals(ranges, start, end)
        return [scan.interval(*span(part)) for part in merged]

    raw_windows = []
    for row in db.execute("""SELECT lower_bound,upper_bound FROM backfill_jobs
        WHERE channel=? AND upper_bound>=? AND lower_bound<?""",
        (view["id"], stamp(start)[:19], scan.format_bound(end))):
        left, right = scan.window(row)
        left, right = max(left, start), min(right + scan.TICK, end)
        if left < right:
            raw_windows.append(scan.interval(left, right))
    result = dict(target=view["target"], evidence_supported=view["capability"]["supported"],
                  raw_window_count=len(raw_windows), raw_window_union=union(raw_windows),
                  run_state=view["run_state"])
    if not result["evidence_supported"]:
        return dict(result, effective_coverage=[], invalidated_coverage=[],
                    unproven=[view["target"]] if start < end else [],
                    known_gaps=None, evidence_insufficient=[view["target"]] if start < end else [],
                    compatible_tasks=None, without_compatible_task=None, stages=None)

    pending = [part for part in view["timeline"] if part["state"] != "confirmed"]
    active = observation.activities().get("backfill")
    threshold = dict(db.execute("SELECT channel,count(*) FROM detail_jobs WHERE channel=? AND priority=1 GROUP BY channel",
                                (view["id"],)))
    states = {}
    for job in jobs:
        states[job["id"]] = observation.backfill_state(
            dict(job, channel=view["id"]), view["source"], view["enabled"], bool(view["verification"]),
            threshold, active, stamp(now), history_limit)
    task_ranges = [part for part in pending if part["job_ids"]]
    progressed_ids = {job["id"] for job in jobs if job["confirmed_page"] or job["covered_until"]}
    return dict(result,
                effective_coverage=union([part for part in view["timeline"] if part["state"] == "confirmed"]),
                invalidated_coverage=union(invalid), verification_pending=union(view.get('verification_pending', [])),
                unproven=union(pending),
                known_gaps=union([part for part in pending if part["state"] != "unknown"]),
                evidence_insufficient=union([part for part in pending if part["state"] == "unknown"]),
                without_compatible_task=union([part for part in pending if not part["job_ids"]]),
                compatible_tasks=dict(
                    count=len(jobs), responsible=union(task_ranges), by_state=dict(Counter(states.values())),
                    in_progress=union([part for part in task_ranges if any(
                        states[job_id] == "running" for job_id in part["job_ids"])]),
                    with_saved_progress=union([part for part in task_ranges if progressed_ids.intersection(part["job_ids"])]),
                    runnable=union([part for part in task_ranges if any(
                        states[job_id] in ("ready", "running") for job_id in part["job_ids"])])))


def queue_counts(db):
    counts = {}
    for row in db.execute("""SELECT channel,coalesce(json_extract(data,'$.attachment_check'),0) attachment,
        count(*) pending,sum(attempts>0) retry,min(first_found) oldest,
        min(CASE WHEN json_extract(data,'$.attachment_check')=1
                 THEN json_extract(data,'$.fetched_at') ELSE first_found END) oldest_phase,
        min(next_try) next_try
        FROM detail_jobs GROUP BY channel,attachment"""):
        counts.setdefault(row["channel"], {})["attachment" if row["attachment"] else "body"] = {
            k: row[k] for k in ("pending", "retry", "oldest", "oldest_phase", "next_try")}
    return counts


def attachment_outcomes(db):
    return {r["channel"]: dict(r) for r in db.execute("""SELECT p.channel,max(p.updated_at) progress,
        sum(p.attachment_state IN ('partial','failed') AND NOT EXISTS (
            SELECT 1 FROM detail_jobs j WHERE j.channel=p.channel AND j.url=p.url
            AND json_extract(j.data,'$.attachment_check')=1)) terminal,
        min(CASE WHEN p.attachment_state IN ('partial','failed') THEN p.updated_at END) first_failure
        FROM dated_notice_processing p JOIN notices n ON n.url=p.resolved_url
        AND json_extract(n.data,'$.fetched_at')=p.fetched_at
        AND json_extract(n.data,'$.published')=p.published
        WHERE p.attachment_state IN ('success','partial','failed') GROUP BY p.channel""")}


def verification_windows(db, key, source, channel, current, start, end):
    if source["id"] != fujian_session.SOURCE:
        return []
    windows = [dict(row) for row in db.execute("""SELECT id,detected_at,recovered_at,channel
        FROM source_verifications WHERE source=? AND channel=? AND recovered_at IS NOT NULL
        AND julianday(detected_at)<julianday(?) AND julianday(recovered_at)>julianday(?) ORDER BY id""",
        (source["id"], key, scan.format_bound(end), scan.format_bound(start)))]
    if current and source.get("manual_verification") and effective_enabled(source, channel):
        windows.append(dict(current))
    result = []
    for row in windows:
        left, right = max(start, time_value(row["detected_at"])), min(end, time_value(row["recovered_at"]) or end)
        if left < right:
            result.append(dict(scan.interval(left, right), verification_id=row["id"],
                               observed_at=row["detected_at"], trigger_channel=row["channel"]))
    return result


def repeat_changes(db, query):
    groups = {}
    for row in db.execute("""SELECT generation,ended_at,error,count(*) occurrences FROM dated_scan_attempts
        WHERE channel=? AND day=? AND fingerprint=? AND result='changed'
        GROUP BY generation,error,ended_at ORDER BY ended_at""", query):
        reason = re.sub(r"^\u7b2c \d+ \u9875", "分页", row["error"])
        group = groups.setdefault(reason, dict(count=0, last=None, generation=None))
        group.update(count=group["count"] + row["occurrences"], last=row["ended_at"], generation=row["generation"])
    return {reason: group for reason, group in groups.items() if group["count"] >= REPEAT_MINIMUM}


def diagnose(db, query, item, jobs, now, service, verification):
    anomalies = []

    def add(code, reason, *, impact=None, observed=None, state="待核", ids=(), **extra):
        anomalies.append(dict(code=code, channel=item["id"], reason=reason, impact=impact,
                              observed_at=observed or stamp(now), observed_label="证据时间" if observed else "本次检测时间",
                              state=state, task_ids=list(ids), **extra))

    target = item["target"]
    start, end = span(target)
    schedule = timedelta(minutes=item["interval_minutes"])
    grace = max(timedelta(minutes=20), 2 * schedule)
    cutoff = min(end, now - grace) if start.date() == now.date() else end
    uncovered = [x for x in item["timeline"] if x["state"] not in ("confirmed", "pending") and not x.get("job_ids")]
    for part in uncovered:
        left, right = span(part)
        right = min(right, cutoff)
        if left < right:
            ids = [job["id"] for job in jobs if span(job["overlap"])[0] <= span(part)[1]
                   and span(job["overlap"])[1] >= left]
            unknown = part["state"] == "unknown"
            add("unknown_target" if unknown else "gap_without_job",
                "缺少可核实的应补范围或完成证据" if unknown else "已知缺口的此段没有有效待补任务",
                impact=scan.interval(left, right), state=("待核" if unknown else
                    "暂停" if not item["enabled"] else "阻塞" if item["blocked"] else "待补"), ids=ids)

    status = item["run_state"]
    last = time_value(item["last_live"])
    if item["enabled"] and not verification and status != "recovering" and (last is None or now - last >= grace):
        reason = {
            "backoff": "来源失败后等待下次调度",
            "upstream": "最近栏目记录显示上游读取失败",
            "blocked": "来源受阻，等待证书或人工验证",
        }.get(status)
        if reason is None:
            if service == "active" and last is None:
                reason = "缺少最新列表的成功读取记录"
            elif service == "active" and item["scheduler_ready"]:
                reason = "超过栏目周期宽限仍未成功读取最新列表"
        if reason:
            add("stale_list", reason, impact=scan.interval(last, now) if last else None,
                state="待核" if service != "active" or last is None else status)
    if verification:
        observed = verification["detected_at"]
        add("captcha", "共享福建省站会话等待人工验证", impact=scan.interval(time_value(observed), now),
            observed=observed, state="阻塞", verification_id=verification["id"])
    for phase, code in (("body", "body_backlog"), ("attachment", "attachment_backlog")):
        queue = item[phase]
        oldest, progress = time_value(queue["oldest_phase"]), time_value(queue["progress"])
        if oldest and now - oldest >= QUEUE_AGE:
            state = "近期有推进" if progress and now - progress < PROGRESS_GRACE else (
                "推进未知" if not progress else "长期积压")
            if not item["enabled"] or item["blocked"]:
                state = "暂停" if not item["enabled"] else "阻塞"
            add(code, f"最早待处理已满 24 小时，待处理 {queue['pending']}，其中重试 {queue['retry']}",
                impact=scan.interval(oldest, now), state=state, next_try=queue["next_try"])
    if item["attachment"]["terminal"]:
        add("attachment_terminal", f"当前可核验版本中，附件部分成功或失败且已结束 {item['attachment']['terminal']} 条",
            state="已终止", observed=item["attachment"]["first_failure"])
    if query:
        checkpoint = item["checkpoint"]
        for reason, group in repeat_changes(db, query).items():
            recovered = (checkpoint and checkpoint["complete"] and
                         checkpoint["generation"] > group["generation"] and not item["review_pending"])
            add("pagination_repeat", f"{reason}（同日同一原因 {group['count']} 次）", impact=target,
                observed=group["last"], state="已恢复" if recovered else "待复核",
                ids=(job["id"] for job in jobs), generation=group["generation"])
    return anomalies


def channel_view(db, entry, saved, day, now, service, current, queues, outcomes, *, diagnostics=True,
                 shadow_history_limit=None):
    key, source, channel = entry
    capability = coverage_capability(*entry)
    start, end = scan.day_start(day), min(scan.day_start(day + timedelta(days=1)), now)
    fingerprint = scan.fingerprint(channel) if capability["supported"] else None
    query = (key, day.isoformat(), fingerprint) if fingerprint else None
    valid, invalid, _, verification_pending = scan.daily_evidence(db, query, now) if query else ([], [], {}, [])
    checkpoint = scan.scan_state(db, query) if query else None
    jobs = day_jobs(db, key, day, start, end, fingerprint)
    timeline = day_timeline(start, end, valid, [*invalid, *verification_pending], jobs)
    unconfirmed = [x for x in timeline if x["state"] != "confirmed"]
    known = [x for x in unconfirmed if x["state"] != "unknown"]
    known_ranges, _ = scan.coverage_intervals(known, start, end)
    first = scan.interval(*span(known_ranges[0])) if known_ranges else None
    live_ids = {job["id"] for job in jobs if job["live"]}
    coverage = ("unknown" if not capability["supported"] else
                "gap" if first else "unknown" if unconfirmed or not valid else "confirmed")
    enabled = effective_enabled(source, channel)
    managed = source["id"] == fujian_session.SOURCE and source.get("manual_verification")
    verification = current if managed and enabled else None
    recovered = fujian_session.pending_latest(db, {key}) if managed and enabled and not current else None
    error_type, next_at = saved.get("error_type"), time_value(saved.get("next_at"))
    blocked = bool(verification or error_type == "certificate" or (error_type == "captcha" and not managed))
    status = ("paused" if not enabled else "blocked" if blocked else "recovering" if recovered else
              "backoff" if error_type and next_at and next_at > now else
              "upstream" if error_type else "running" if service == "active" else "unknown")
    item = dict(id=key, name=channel["name"], source=source["id"], source_name=source["name"],
                region=source.get("region") or "全国", enabled=enabled, target=scan.interval(start, end),
                capability=capability, coverage=coverage, earliest_gap=first,
                continuous_through=(unconfirmed[0]["start"] if unconfirmed else scan.format_bound(end)) if valid else None,
                timeline=timeline, review_pending=any(x["state"] == "review" for x in timeline),
                verification_pending=[scan.interval(*span(part)) for part in verification_pending],
                blocked=blocked, run_state=status, list_status=saved.get("status"), error=saved.get("error"),
                blocked_reason=("共享福建省站会话待人工验证" if verification else saved.get("error") if blocked else None),
                next_at=saved.get("next_at"), scheduler_ready=not next_at or next_at <= now,
                interval_minutes=list_interval_minutes(source),
                last_success=max(filter(None, (saved.get("last_list"), saved.get("last_backfill_list"))), default=None),
                last_live=saved.get("last_list"), last_backfill=saved.get("last_backfill_list"), checkpoint=dict(checkpoint) if checkpoint else None,
                verification=dict(id=verification["id"], trigger_channel=verification["channel"]) if verification else None,
                recovered_at=recovered["recovered_at"] if recovered else None,
                blocked_intervals=verification_windows(db, key, source, channel, current, start, end),
                task_count=len(jobs), live_gap=any(live_ids.intersection(x.get("job_ids", ())) for x in unconfirmed),
                gap_seconds=(span(first)[1] - span(first)[0]).total_seconds() if first else None)
    for phase in ("body", "attachment"):
        item[phase] = dict(queues.get(key, {}).get(phase, {}))
        for field, default in (("pending", 0), ("retry", 0), ("oldest", None), ("oldest_phase", None), ("next_try", None)):
            item[phase].setdefault(field, default)
    item["body"]["progress"] = saved.get("last_ingest")
    item["attachment"].update(progress=outcomes.get(key, {}).get("progress"),
                              terminal=outcomes.get(key, {}).get("terminal") if query else None,
                              first_failure=outcomes.get(key, {}).get("first_failure"))
    if diagnostics:
        item["anomalies"] = diagnose(db, query, item, jobs, now, service, verification)
    if shadow_history_limit is not None:
        item["shadow"] = shadow_day(db, item, jobs, invalid, now, shadow_history_limit)
    return item, jobs


def snapshot(db, entries):
    saved = {r["id"]: json.loads(r["data"]) for r in db.execute("SELECT id,data FROM channels")}
    keys = {key for key, source, channel in entries if source["id"] == fujian_session.SOURCE
            and source.get("manual_verification") and effective_enabled(source, channel)}
    current = fujian_session.active_verification(db, keys) if keys else None
    return saved, current, queue_counts(db), attachment_outcomes(db)


def summary(db, entries, day, now, service):
    saved, current, queues, outcomes = snapshot(db, entries)
    items = []
    for entry in entries:
        item, _ = channel_view(db, entry, saved.get(entry[0], {}), day, now, service, current, queues, outcomes)
        for field in ("timeline", "checkpoint", "blocked_intervals"):
            item.pop(field)
        items.append(item)
    items.sort(key=lambda x: (not x["live_gap"], (x["earliest_gap"] or {}).get("start", "~"),
                              -(x["gap_seconds"] or 0), x["blocked"], x["id"]))
    counts = Counter(x["coverage"] for x in items)
    service_diagnostic = (None if service == "active" else dict(
        observed_at=stamp(now), observed_label="本次检测时间", state="待核" if service == "unknown" else "未推进",
        reason="缺少采集调度心跳" if service == "unknown" else "采集调度心跳已超过 60 秒"))
    return dict(date=day.isoformat(), calculated_at=stamp(now), service=service, service_diagnostic=service_diagnostic, channels=items,
                target=scan.interval(scan.day_start(day), min(scan.day_start(day + timedelta(days=1)), now)),
                coverage={k: counts[k] for k in ("confirmed", "gap", "unknown")},
                flags=dict(paused=sum(not x["enabled"] for x in items), blocked=sum(x["blocked"] for x in items),
                           review=sum(x["review_pending"] for x in items)),
                queues={
                    "body": queue_totals(queues, "body"),
                    "attachment": dict(queue_totals(queues, "attachment"),
                                       terminal=sum(x["attachment"]["terminal"] or 0 for x in items)),
                })


def queue_totals(queues, phase):
    return {key: sum(counts.get(phase, {}).get(key, 0) for counts in queues.values())
            for key in ("pending", "retry")}
