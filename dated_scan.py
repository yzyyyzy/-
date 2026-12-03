import asyncio
import json
import logging
from datetime import datetime, time, timedelta
from hashlib import sha256
from itertools import chain, groupby
from time import perf_counter
from weakref import WeakKeyDictionary, WeakValueDictionary

import coverage_audit as audit
import runtime_observation as observation
from source_validator import CollectionPaused, SHARED_CHANNEL_ADAPTERS as CHANNELS
from collector import check_collection, dated_procurement_candidate, dated_procurement_page, dated_procurement_query
from storage import TZ, connection, encode, now, stamp

LOG = logging.getLogger("monitor")
LOCKS = WeakValueDictionary()
VERIFIED_HEADS = WeakKeyDictionary()
LIVE_JOBS = set()
TICK = timedelta(milliseconds=1)
LAST_PAGE = "last_page"
EMPTY = "empty"


def enabled(key, channel):
    return key in CHANNELS and channel.get("adapter") == CHANNELS[key] and not channel.get("browser_list")


def fingerprint(channel):
    return sha256(encode(dated_procurement_query(channel)).encode()).hexdigest()


def day_start(day):
    return datetime.combine(day, time.min, TZ)


def window(job):
    return tuple(datetime.fromisoformat(job[key]).astimezone(TZ) for key in ("lower_bound", "upper_bound"))


def job_identity(job):
    return tuple(job[key] for key in ("id", "channel", "lower_bound", "upper_bound"))


def days(job):
    lower, upper = window(job)
    day = lower.date()
    while day <= upper.date():
        yield day
        day += timedelta(days=1)


def day_end(day):
    return day_start(day + timedelta(days=1)) - TICK


def format_bound(value):
    return value.isoformat(timespec="milliseconds")


def first_uncovered(job, applied):
    lower, upper = window(job)
    for day in days(job):
        begin, end = max(lower, day_start(day)), min(upper, day_end(day))
        covered = applied.get(day.isoformat())
        if covered:
            begin = max(begin, datetime.fromisoformat(covered) + TICK)
        if begin <= end:
            return begin, end


def job_progress(db, job_id, query_hash):
    return dict(db.execute(
        "SELECT day,covered_until FROM dated_job_days WHERE job_id=? AND fingerprint=?",
        (job_id, query_hash)))


def status(db, key, channel):
    query_hash = fingerprint(channel)
    oldest = None
    oldest_live = None
    for job in db.execute("SELECT * FROM backfill_jobs WHERE channel=?", (key,)):
        if not applicable_job(job, query_hash):
            continue
        gap = first_uncovered(job, job_progress(db, job["id"], query_hash))
        if not gap:
            continue
        if oldest is None or gap < oldest:
            oldest = gap
        if (not job["silent"] or json.loads(job["cursor"]).get("live_window")) and (
                oldest_live is None or gap[0] < oldest_live):
            oldest_live = gap[0]
    recent = db.execute("""SELECT day AS date,lower_bound,upper_bound,confirmed_page,completed_at,reason
        FROM dated_list_coverage WHERE channel=? AND fingerprint=?
        ORDER BY completed_at DESC,upper_bound DESC LIMIT 1""", (key, query_hash)).fetchone()
    return dict(oldest_uncovered=dict(zip(("lower_bound", "upper_bound"), map(format_bound, oldest))) if oldest else None,
                latest_list_coverage=dict(recent) if recent else None), format_bound(oldest_live) if oldest_live else None


def interval(start, end):
    return dict(start=format_bound(start), end=format_bound(end))


def applicable_job(job, query_hash):
    repair = json.loads(job["cursor"]).get("coverage_repair")
    return not repair or repair == query_hash


def coverage_evidence(row, calculated_at):
    try:
        lower, upper, completed = (datetime.fromisoformat(row[field]) for field in
                                   ("lower_bound", "upper_bound", "completed_at"))
        day = datetime.fromisoformat(row["day"]).date()
    except (TypeError, ValueError):
        return None
    if any(value.tzinfo is None for value in (lower, upper, completed)):
        return None
    lower, upper, completed = (value.astimezone(TZ) for value in (lower, upper, completed))
    # The stored upper bound includes the last observed millisecond.
    if lower > upper or upper > completed or completed > calculated_at:
        return None
    left = max(lower, day_start(day))
    right = min(upper + TICK, day_start(day + timedelta(days=1)), calculated_at)
    if left >= right:
        return None
    return dict(date=row["day"], generation=row["generation"], **interval(left, right), observed_through=format_bound(upper),
                reason=row["reason"], confirmed_page=row["confirmed_page"], completed_at=format_bound(completed))


def coverage_intervals(evidence, start, end):
    merged = []
    for proof in sorted(evidence, key=lambda item: item["start"]):
        left = max(start, datetime.fromisoformat(proof["start"]))
        right = min(end, datetime.fromisoformat(proof["end"]))
        if left >= right:
            continue
        if merged and left <= merged[-1][1]:
            previous_start, previous_end, proofs = merged[-1]
            proofs.append(proof)
            merged[-1] = previous_start, max(previous_end, right), proofs
        else:
            merged.append((left, right, [proof]))
    confirmed, unconfirmed = [], []
    cursor = start
    for left, right, proofs in merged:
        if cursor < left:
            unconfirmed.append(interval(cursor, left))
        confirmed.append(dict(**interval(left, right), evidence=proofs))
        cursor = right
    if cursor < end:
        unconfirmed.append(interval(cursor, end))
    return confirmed, unconfirmed


def covered_range(value):
    return tuple(datetime.fromisoformat(value[key]) for key in ("start", "end"))


def daily_evidence(db, query, calculated_at):
    invalidations = {r["generation"]: dict(r) for r in db.execute("""SELECT * FROM dated_coverage_invalidations
        WHERE channel=? AND day=? AND fingerprint=? AND julianday(detected_at)<=julianday(?) ORDER BY generation DESC""",
        (*query, format_bound(calculated_at)))}
    proofs = (coverage_evidence(row, calculated_at) for row in db.execute(
        """SELECT * FROM dated_list_coverage WHERE channel=? AND day=? AND fingerprint=?
        AND reason IN (?,?) AND confirmed_page>0""", (*query, LAST_PAGE, EMPTY)))
    rechecking = audit.pending_recheck(db, query, format_bound(calculated_at))
    valid, invalid, pending = [], [], []
    for proof in filter(None, proofs):
        target = invalid if proof["generation"] in invalidations else pending if rechecking else valid
        target.append(proof)
    return valid, invalid, invalidations, pending


def coverage_detail(db, key, channel, day, calculated_at, *, source=None, before_attempt=None, before_round=None,
                    after_article=None):
    calculated_at = datetime.fromisoformat(format_bound(calculated_at.astimezone(TZ)))
    start = day_start(day)
    next_day = day_start(day + timedelta(days=1))
    end = min(next_day, calculated_at)
    supported = enabled(key, channel)
    confirmed, unconfirmed, latest = [], [], None
    metadata = dict(review_pending=[], invalidations=[], rounds=[], attempts=[], reconciliation=None,
                    next_attempt=None, next_round=None, latest_effective_completion=None, verification_pending=[])
    query_hash = fingerprint(channel) if supported else None
    if supported:
        conditions = """channel=? AND fingerprint=? AND reason IN (?,?) AND confirmed_page>0"""
        args = (key, query_hash, LAST_PAGE, EMPTY)
        query = (key, day.isoformat(), query_hash)
        valid, invalid, invalidations, pending = daily_evidence(db, query, calculated_at)
        metadata["verification_pending"] = pending
        confirmed, unconfirmed = coverage_intervals(valid, start, end)
        cutoff = stamp(calculated_at + timedelta(seconds=1))[:19]
        latest = latest_coverage(db, conditions, args, cutoff, calculated_at)
        metadata.update(audit_detail(db, query, confirmed, unconfirmed, valid, invalid, invalidations,
                                     source, before_attempt, before_round, after_article, pending=pending))
        metadata["latest_effective_completion"] = latest_coverage(
            db, conditions + f""" AND NOT EXISTS (SELECT 1 FROM dated_coverage_invalidations i
                WHERE i.channel=c.channel AND i.day=c.day AND i.fingerprint=c.fingerprint
                AND i.generation=c.generation AND julianday(i.detected_at)<=julianday(?))
                AND NOT EXISTS (SELECT 1 FROM dated_scan_attempts a WHERE a.channel=c.channel
                AND a.day=c.day AND a.fingerprint=c.fingerprint AND {audit.RECHECK_PENDING_SQL})""",
            (*args, *(format_bound(calculated_at),) * 3), cutoff, calculated_at)
    oldest = unconfirmed[0] if unconfirmed else None
    return dict(date=day.isoformat(), calculated_at=format_bound(calculated_at), target=interval(start, end),
                evidence_supported=supported, confirmed=confirmed, unconfirmed=unconfirmed,
                continuous_through=(oldest["start"] if oldest else format_bound(end)) if supported else None,
                earliest_unconfirmed=oldest, latest_completion=latest,
                pending_jobs=pending_jobs(db, key, start, end, next_day, query_hash), **metadata)


def latest_coverage(db, conditions, args, cutoff, calculated_at):
    for row in db.execute(f"""SELECT * FROM dated_list_coverage c WHERE {conditions}
        AND completed_at<? ORDER BY completed_at DESC,upper_bound DESC""", (*args, cutoff)):
        if proof := coverage_evidence(row, calculated_at):
            return proof


def audit_detail(db, query, confirmed, unconfirmed, valid, invalid, invalidations, source, before_attempt, before_round,
                 after_article, *, pending=()):
    review = []
    for gap in unconfirmed:
        left, right = covered_range(gap)
        overlaps, _ = coverage_intervals((*invalid, *pending), left, right)
        review.extend(dict(start=x["start"], end=x["end"]) for x in overlaps)
    rounds, next_round = audit.page(db, "dated_scan_rounds", "generation", query, before_round, 15)
    attempts, next_attempt = audit.page(db, "dated_scan_attempts", "id", query, before_attempt, 20)
    for attempt in attempts:
        attempt["checks"] = json.loads(attempt["checks"])
    membership = {row["generation"]: row for row in db.execute("""SELECT generation,reported_total,membership_at
        FROM dated_scan_rounds WHERE channel=? AND day=? AND fingerprint=? AND membership_at IS NOT NULL""", query)}
    reconciliation = None
    if confirmed and source:
        tracked = [p for p in valid if p["generation"] in membership]
        members = {}
        for span in confirmed:
            left, right = covered_range(span)
            _, unknown = coverage_intervals(tracked, left, right)
            if unknown:
                break
            remaining = [span]
            for proof in sorted(tracked, key=lambda p: (p["generation"], p["completed_at"]), reverse=True):
                proof_start, proof_end = covered_range(proof)
                uncovered = []
                for part in remaining:
                    start, end = covered_range(part)
                    a, b = max(start, proof_start), min(end, proof_end)
                    if a >= b:
                        uncovered.append(part)
                        continue
                    for member in audit.round_members(db, query, proof["generation"], a, b):
                        previous = members.get(member["article_id"])
                        if previous is None or member["generation"] > previous["generation"]:
                            members[member["article_id"]] = member
                    if start < a:
                        uncovered.append(interval(start, a))
                    if b < end:
                        uncovered.append(interval(b, end))
                remaining = uncovered
                if not remaining:
                    break
        else:
            totals = [dict(membership[generation]) for generation in sorted({p["generation"] for p in tracked})]
            reconciliation = dict(**audit.processing_counts(db, query[0], source, members.values(), after_article),
                                  reported=totals)
    return dict(review_pending=review, invalidations=[dict(entry, evidence=[
                    p for p in invalid if p["generation"] == generation])
                for generation, entry in invalidations.items()], rounds=rounds, attempts=attempts,
                next_attempt=next_attempt, next_round=next_round, reconciliation=reconciliation)


def pending_jobs(db, key, start, end, next_day, query_hash):
    jobs = []
    for row in db.execute("""SELECT id,lower_bound,upper_bound,silent,next_try,error,cursor FROM backfill_jobs
        WHERE channel=? AND upper_bound>=? AND lower_bound<? ORDER BY lower_bound,id""",
                          (key, start.isoformat()[:19], next_day.isoformat()[:19])):
        lower, upper = window(row)
        left, right = max(start, lower), min(end, upper + TICK)
        if left < right and applicable_job(row, query_hash):
            job = dict(row, overlap=interval(left, right))
            job["coverage_repair"] = bool(json.loads(job.pop("cursor")).get("coverage_repair"))
            jobs.append(job)
    return jobs


def anchor(records):
    # Tied announcements can be permuted inside a page. Crossing a page still changes its membership.
    return [(published, sorted((audit.source_id(row["url"]), row.get("title", ""),
                                row.get("number") or "", row.get("buyer") or "") for row in tied))
            for published, tied in groupby(records, key=lambda row: row["published"])]


def scan_state(db, query):
    return db.execute(
        "SELECT * FROM dated_list_scans WHERE channel=? AND day=? AND fingerprint=?", query).fetchone()


def page_records(db, query, page):
    row = db.execute("""SELECT records FROM dated_list_pages
        WHERE channel=? AND day=? AND fingerprint=? AND page=?""", (*query, page)).fetchone()
    return json.loads(row["records"]) if row else []


def proof_survives_complete_read(db, query, scan, current, day):
    """Retain a whole earlier proof only if a complete response independently confirms its range."""
    bound = db.execute("""SELECT max(upper_bound) FROM dated_list_coverage
        WHERE channel=? AND day=? AND fingerprint=? AND generation=?""",
                       (*query, scan["generation"])).fetchone()[0]
    if not bound:
        return False
    try:
        cutoff = datetime.fromisoformat(bound)
    except (TypeError, ValueError):
        return False
    if cutoff.tzinfo is None:
        return False
    previous = [row for page in range(1, scan["confirmed_page"] + 1) for row in page_records(db, query, page)]
    if len(previous) != scan["total"]:
        return False

    def members(records):
        result = {}
        seen = set()
        for row in records:
            try:
                published = datetime.fromisoformat(row["published"])
                identity = audit.source_id(row["url"])
            except (KeyError, TypeError, ValueError):
                return None
            # Midnight values whose precision cannot be independently established stay conservative.
            if (row.get("published_precision") != "time" or published.tzinfo is None or
                    published.astimezone(TZ).date() != day or published.astimezone(TZ).time() == time.min or
                    identity in seen):
                return None
            seen.add(identity)
            if published <= cutoff:
                result[identity] = (published, row.get("title"), row.get("number"), row.get("buyer"))
        return result

    old_members = members(previous)
    return old_members is not None and old_members == members(current)


def scan_windows(db, query, day, generation):
    key, day_text, query_hash = query
    jobs = db.execute("""SELECT j.*,d.generation,d.applied_page,d.covered_until
        FROM backfill_jobs j LEFT JOIN dated_job_days d
          ON d.job_id=j.id AND d.day=? AND d.fingerprint=?
        WHERE j.channel=? AND j.upper_bound>=? AND j.lower_bound<?
        AND coalesce(json_extract(j.cursor,'$.coverage_repair'),?)=?
        ORDER BY j.id""", (day_text, query_hash, key, stamp(day_start(day))[:19],
                           stamp(day_start(day + timedelta(days=1)))[:19], query_hash, query_hash))
    return [(job, job["applied_page"] if job["generation"] == generation else 0, *window(job)) for job in jobs]


def queue_discoveries(db, key, pending, observations, channel, enqueue, live_job):
    candidates = {}
    for page, rows in observations:
        for row in rows:
            published = datetime.fromisoformat(row["published"])
            matching = [job for job, applied, lower, upper in pending
                        if (page is None or applied < page) and lower <= published <= upper]
            if not matching or not (item := dated_procurement_candidate(row, channel)):
                continue
            if all(json.loads(job["cursor"]).get("coverage_repair") for job in matching):
                old = db.execute("SELECT data FROM notices WHERE url=? AND source=?",
                                 (item["url"], key.rsplit("-", 1)[0])).fetchone()
                if old and json.loads(old["data"]).get("published") == item["published"]:
                    continue
            priority = 0 if any(job_identity(job) == live_job or job_identity(job) in LIVE_JOBS
                                for job in matching) else 1
            silent = all(job["silent"] for job in matching)
            previous = candidates.get(item["url"])
            if previous:
                previous_item, old_priority, old_silent = previous
                if published < datetime.fromisoformat(previous_item["published"]):
                    item = previous_item
                priority, silent = min(priority, old_priority), silent and old_silent
            candidates[item["url"]] = item, priority, silent
    first_found = stamp()
    groups = {}
    for item, priority, silent in candidates.values():
        groups.setdefault((priority, silent), []).append(item)
    for (priority, silent), items in groups.items():
        enqueue(db, key, items, first_found, priority, silent=silent)
    return sum(priority == 0 for _, priority, _ in candidates.values())


def apply_pages(db, query, day, scan, channel, enqueue, on_close, live_job, discovered=()):
    key, day_text, query_hash = query
    generation = scan["generation"]
    confirmed = scan["confirmed_page"]
    pending = scan_windows(db, query, day, generation)
    if not pending:
        return 0
    pages = ((page, page_records(db, query, page))
             for page in range(min(applied for _, applied, _, _ in pending) + 1, confirmed + 1))
    # Independently observed rows can become candidates without claiming a page checkpoint.
    count = queue_discoveries(db, key, pending, chain(((None, rows) for rows in discovered), pages),
                              channel, enqueue, live_job)
    for job, _, lower, upper in pending:
        covered = job["covered_until"]
        if scan["complete"]:
            observed = datetime.fromisoformat(scan["observed_at"])
            proven = min(upper, day_end(day), observed)
            if proven >= max(lower, day_start(day)):
                covered = max(covered or "", format_bound(proven))
        db.execute("""INSERT INTO dated_job_days VALUES(?,?,?,?,?,?)
            ON CONFLICT(job_id,day,fingerprint) DO UPDATE SET generation=excluded.generation,
            applied_page=excluded.applied_page,covered_until=excluded.covered_until""",
                   (job["id"], day_text, query_hash, generation, confirmed, covered))
        if covered and not first_uncovered(job, job_progress(db, job["id"], query_hash)):
            db.execute("DELETE FROM backfill_jobs WHERE id=?", (job["id"],))
            on_close(db, job)
    observation.record(key, "pagination", "extra_window_page_applications",
                       sum(confirmed - applied for _, applied, _, _ in pending) -
                       (confirmed - min(applied for _, applied, _, _ in pending)), db=db)
    return count


class ListChanged(ValueError):
    pass


async def advance(fetcher, key, channel, day, *, enqueue, on_close, write_state, live_job=None,
                  refresh=False, through=None):
    """Read at most one new page. Page data and all resulting changes commit together."""
    query = (key, day.isoformat(), fingerprint(channel))
    lock = LOCKS.setdefault(query, asyncio.Lock())
    purpose = "latest" if live_job is not None else "backfill"
    queued_at = perf_counter() if lock.locked() else None
    async with lock:
        with connection(read_only=True) as db:
            saved = scan_state(db, query)
            interrupted = audit.pending_recheck(db, query, format_bound(now()))
        if interrupted:
            # No committed outcome proves what the previous process saw.
            with connection() as db:
                db.execute("BEGIN IMMEDIATE")
                current_time = format_bound(now())
                audit.invalidate(db, query, saved["generation"], current_time, "上次覆盖复验未提交", current_time)
                audit.close_recheck(db, interrupted["id"], current_time)
                observation.record(key, "pagination", "interrupted_recheck_revoked", db=db)
        with connection(read_only=True) as db:
            saved = scan_state(db, query)
            confirmed = saved["confirmed_page"] if saved else 0
            head = page_records(db, query, 1) if confirmed else []
            tail = page_records(db, query, confirmed) if confirmed > 1 else head
            old_generation = saved["generation"] if saved else 0
            round_row = db.execute("""SELECT * FROM dated_scan_rounds
                WHERE channel=? AND day=? AND fingerprint=? AND generation=?""", (*query, old_generation)).fetchone()
        started = stamp()
        if saved and saved["next_try"] > started and live_job is None:
            return None, saved["error"], saved["next_try"]

        last_read = None
        checks = []
        discoveries = []
        request_failed = False
        validated_head = None

        async def read(page, action):
            nonlocal last_read, validated_head, request_failed
            check_collection(fetcher)
            if page == 1 and action == "head" and queued_at is not None and confirmed:
                prior = VERIFIED_HEADS.get(lock)
                if (prior and prior["at"] > queued_at and prior["generation"] == old_generation and
                        prior["total"] == saved["total"] and prior["signature"] == anchor(head)):
                    checks.append(dict(page=1, action="shared_head", total=prior["total"],
                                       digest=audit.digest(prior["signature"])))
                    observation.record(key, "pagination", "shared_head_pending_commit")
                    return head, prior["done"], prior["total"]
            requested = perf_counter()
            try:
                response = await dated_procurement_page(
                    fetcher, channel, page - 1, day_start(day), day_end(day), with_total=True)
                last_read = stamp()
                discoveries.append(response[0])
                signature = anchor(response[0])
                if page == 1:
                    validated_head = dict(at=perf_counter(), signature=signature, done=response[1], total=response[2])
                checks.append(dict(page=page, action=action, total=response[2],
                                   digest=audit.digest(anchor(response[0]))))
                return response
            except Exception:
                request_failed = True
                checks.append(dict(page=page, action=action, result="failed"))
                raise
            finally:
                observation.record(key, "pagination", action)
                observation.record(key, "pagination", "request_ms", round((perf_counter() - requested) * 1000))
                LOG.info("政采列表请求 %s %s %s page=%s %s %s",
                         key, query[1], query[2][:12], page, purpose, action)

        def differs(actual, expected, total):
            if actual[2] == total and anchor(actual[0]) == anchor(expected):
                return False
            checks[-1].update(expected_total=total, expected_digest=audit.digest(anchor(expected)))
            return True

        def verify(actual, expected, total):
            if differs(actual, expected, total):
                raise ListChanged(f"第 {checks[-1]['page']} 页列表锚点或总数变化，待重新校验")

        new_page = None
        refreshed = False
        complete = bool(confirmed and saved["complete"])
        reset = False
        rebased = False
        checked = False
        drift = None
        reason = "列表页锚点或总数变化，待重新校验"
        sweep_started = round_row["sweep_started"] if round_row else None
        next_middle = round_row["next_middle"] if round_row else 2
        observed = None
        verifying = bool(confirmed and not complete and sweep_started)
        starting_verification = False
        finishing_verification = False

        async def after_prefix(prefix, prefix_total):
            page = confirmed + 1
            actual = await read(page, "new")
            if actual[2] != prefix_total or not actual[0]:
                raise ListChanged("列表总数变化或续页为空，待重新校验")
            if actual[1]:
                final_head = await read(1, "finish")
                if differs(final_head, prefix, prefix_total):
                    return 1, final_head, True
            return page, actual, False

        recheck_id = None
        if complete and (refresh or (through and datetime.fromisoformat(saved["observed_at"]) < through)):
            check_collection(fetcher)
            with connection() as db:
                db.execute("BEGIN IMMEDIATE")
                marked = format_bound(now())
                recheck_id = audit.attempt(db, query, old_generation, marked, marked, "rechecking", [])
        try:
            if not confirmed:
                records, complete, total = await read(1, "new")
                new_page = 1
            elif verifying or refresh or (complete and through and datetime.fromisoformat(saved["observed_at"]) < through):
                actual = await read(1, "head")
                checked = True
                changed = differs(actual, head, saved["total"])
                same_prefix = confirmed == 1 and not complete and anchor(actual[0]) == anchor(head) and not actual[1]
                if same_prefix and (changed or live_job is not None):
                    drift = list(checks) if changed else None
                    new_page, (records, complete, total), reset = await after_prefix(actual[0], actual[2])
                    rebased = changed and not reset
                elif changed:
                    records, complete, total = actual
                    new_page, reset = 1, True
                elif complete or verifying:
                    sweep_started = sweep_started or started
                    if confirmed > 1:
                        verify(await read(confirmed, "tail"), tail, saved["total"])
                    middle_limit = confirmed - int(verifying)
                    if next_middle < middle_limit:
                        with connection(read_only=True) as db:
                            middle = page_records(db, query, next_middle)
                        verify(await read(next_middle, "middle"), middle, saved["total"])
                        next_middle += 1
                    if next_middle >= middle_limit:
                        observed = sweep_started
                        refreshed = observed > saved["observed_at"] or not (round_row and round_row["membership_at"])
                        finishing_verification = verifying
                        sweep_started, next_middle = None, 2
            elif not complete:
                actual = await read(confirmed, "anchor")
                changed = differs(actual, tail, saved["total"])
                same_prefix = confirmed == 1 and anchor(actual[0]) == anchor(head) and not actual[1]
                if changed and not same_prefix:
                    drift = list(checks)
                    if confirmed != 1:
                        # The continuation budget has not been used. Start from a real page 1.
                        try:
                            actual = await read(1, "restart_head")
                        except CollectionPaused:
                            raise
                        except Exception as exc:
                            raise ListChanged(reason) from exc
                    records, complete, total = actual
                    new_page, reset = 1, True
                else:
                    drift = list(checks) if changed else None
                    new_page, (records, complete, total), reset = await after_prefix(
                        actual[0] if same_prefix else head, actual[2])
                    rebased = changed and not reset

            # Four or more pages leave at least one interior page outside the final anchor/new/head checks.
            starting_verification = bool(new_page and new_page > 3 and complete)
            if starting_verification:
                complete = False
                sweep_started, next_middle = started, 2
            check_collection(fetcher)
            with connection() as db:
                db.execute("BEGIN IMMEDIATE")
                writing = perf_counter()
                if new_page and new_page > 1:
                    seen = {audit.source_id(row["url"]) for page in db.execute("""SELECT records FROM dated_list_pages
                        WHERE channel=? AND day=? AND fingerprint=?""", query) for row in json.loads(page["records"])}
                    if seen.intersection(audit.source_id(row["url"]) for row in records):
                        raise ListChanged("列表续页重复返回公告，待重新校验")
                finished = stamp()
                if reset:
                    audit.save_round(db, query, saved)
                    preserve = bool(saved["complete"] and new_page == 1 and complete and len(records) == total and
                                    proof_survives_complete_read(db, query, saved, records, day))
                    audit.invalidate(db, query, old_generation, finished, reason, finished, preserve_current=preserve)
                    audit.attempt(db, query, old_generation, started, finished, "changed", drift or checks, reason)
                    observation.record(key, "pagination", "restart_reused_head", db=db)
                    if saved["complete"]:
                        outcome = "prior_coverage_preserved" if preserve else "coverage_revalidation_required"
                        observation.record(key, "pagination", outcome, db=db)
                elif checked and not new_page and complete and refreshed:
                    observation.record(key, "pagination", "coverage_revalidated", db=db)
                if rebased:
                    observation.record(key, "pagination", "verified_prefix_continued", db=db)
                if new_page == 1:
                    db.execute("DELETE FROM dated_list_pages WHERE channel=? AND day=? AND fingerprint=?", query)
                    db.execute("""INSERT INTO dated_list_scans(channel,day,fingerprint,generation,observed_at,
                        confirmed_page,total,complete,last_read) VALUES(?,?,?,?,?,1,?,?,?)
                        ON CONFLICT(channel,day,fingerprint) DO UPDATE SET
                        generation=excluded.generation,observed_at=excluded.observed_at,confirmed_page=1,
                        total=excluded.total,complete=excluded.complete,last_read=excluded.last_read""",
                               (*query, (saved["generation"] if saved else 0) + 1, started, total, complete, finished))
                    audit.replacement(db, query, old_generation + 1)
                elif new_page:
                    db.execute("""UPDATE dated_list_scans SET confirmed_page=?,complete=?,last_read=?,total=?
                        WHERE channel=? AND day=? AND fingerprint=?""", (new_page, complete, finished, total, *query))
                elif checked:
                    db.execute("""UPDATE dated_list_scans SET last_read=?,observed_at=?,complete=?
                        WHERE channel=? AND day=? AND fingerprint=?""",
                               (finished, observed if refreshed else saved["observed_at"],
                                int(complete or finishing_verification), *query))
                if new_page:
                    db.execute("INSERT INTO dated_list_pages VALUES(?,?,?,?,?)", (*query, new_page, encode(records)))
                    observation.record(key, purpose, "page_checkpoint", db=db)
                if new_page or checked:
                    db.execute("""UPDATE dated_list_scans SET next_try='',error='',failures=0
                        WHERE channel=? AND day=? AND fingerprint=?""", query)
                scan = scan_state(db, query)
                if new_page or checked:
                    audit.save_round(db, query, scan)
                    audit.attempt(db, query, scan["generation"], started, finished,
                                  "complete" if scan["complete"] and (new_page or refreshed) else
                                  "checked" if checked and not reset else "advanced", checks)
                if starting_verification or (checked and not reset and (complete or verifying)):
                    db.execute("""UPDATE dated_scan_rounds SET sweep_started=?,next_middle=?
                        WHERE channel=? AND day=? AND fingerprint=? AND generation=?""",
                               (sweep_started, next_middle, *query, scan["generation"]))
                if scan["complete"] and (new_page or refreshed):
                    observed = min(day_end(day), datetime.fromisoformat(scan["observed_at"]))
                    last = records if new_page else tail
                    db.execute("""INSERT OR IGNORE INTO dated_list_coverage VALUES(?,?,?,?,?,?,?,?,?)""",
                               (*query, scan["generation"], format_bound(day_start(day)), format_bound(observed),
                                scan["confirmed_page"], finished, EMPTY if not last else LAST_PAGE))
                    if new_page or not (round_row and round_row["membership_at"]):
                        audit.snapshot_membership(db, query, scan["generation"], finished, (
                            row for page in range(1, scan["confirmed_page"] + 1)
                            for row in page_records(db, query, page) if dated_procurement_candidate(row, channel)))
                extras = discoveries if reset else ()
                count = apply_pages(db, query, day, scan, channel, enqueue, on_close, live_job, extras)
                if new_page or checked:
                    update = {"last_list" if live_job is not None else "last_backfill_list": finished}
                    if new_page and live_job is None:
                        update["last_backfill_progress"] = dict(
                            date=query[1], page=new_page, time=finished, restarted=reset)
                    write_state(db, key, update)
                observation.record(key, "pagination", "apply_ms", round((perf_counter() - writing) * 1000), db=db)
                observation.record(key, "pagination", "head_requests_avoided",
                                   sum(entry["action"] == "shared_head" for entry in checks), db=db)
                current_head = anchor(records if new_page == 1 else head) if validated_head else None
                audit.close_recheck(db, recheck_id, format_bound(now()))
            # A queued consumer may only use a head whose transaction actually committed.
            if (validated_head and current_head == validated_head["signature"] and
                    scan["total"] == validated_head["total"]):
                VERIFIED_HEADS[lock] = dict(validated_head, generation=scan["generation"])
            return (scan["confirmed_page"], count), "", ""
        except CollectionPaused:
            raise
        except Exception as exc:
            check_collection(fetcher)
            error = str(exc)[:220] or type(exc).__name__
            failures = (saved["failures"] if saved else 0) + 1
            retry = stamp(now() + timedelta(seconds=min(60 * 2 ** min(failures - 1, 6), 3600)))
            changed_since_saved = reset or isinstance(exc, ListChanged)
            with connection() as db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("""INSERT INTO dated_list_scans(channel,day,fingerprint,generation,observed_at,
                    total,last_read,next_try,error,failures) VALUES(?,?,?,0,'',-1,?,?,?,?)
                    ON CONFLICT(channel,day,fingerprint) DO UPDATE SET next_try=excluded.next_try,
                    error=excluded.error,failures=excluded.failures,
                    last_read=max(dated_list_scans.last_read,excluded.last_read)""",
                           (*query, last_read or "", retry, error, failures))
                if last_read:
                    write_state(db, key, {"last_list" if live_job is not None else "last_backfill_list": last_read})
                audit.attempt(db, query, old_generation, started, stamp(),
                              "changed" if changed_since_saved else "failed", checks, error)
                if discoveries and (isinstance(exc, ListChanged) or request_failed):
                    windows = scan_windows(db, query, day, old_generation)
                    queue_discoveries(db, key, windows, ((None, rows) for rows in discoveries),
                                      channel, enqueue, live_job)
                if changed_since_saved:
                    # The page transaction rolled back; an observed contradiction still revokes the old proof.
                    observation.record(key, "pagination", "anchor_changed_no_progress", db=db)
                    audit.save_round(db, query, saved)
                    audit.invalidate(db, query, old_generation, stamp(), error, retry)
                    if saved and saved["complete"]:
                        observation.record(key, "pagination", "coverage_revalidation_required", db=db)
                if changed_since_saved or request_failed:
                    audit.close_recheck(db, recheck_id, format_bound(now()))
            return None, error, retry
