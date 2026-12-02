import asyncio
import json
import logging
from datetime import datetime, time, timedelta
from hashlib import sha256
from weakref import WeakValueDictionary

from source_validator import CollectionPaused, SHARED_CHANNEL_ADAPTERS as CHANNELS
from collector import check_collection, dated_procurement_candidate, dated_procurement_page, dated_procurement_query
from storage import TZ, connection, encode, now, stamp

LOG = logging.getLogger("monitor")
LOCKS = WeakValueDictionary()
LIVE_JOBS = set()
TICK = timedelta(milliseconds=1)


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


def anchor(records):
    return [(row["url"], row["published"]) for row in records]


def scan_state(db, query):
    return db.execute(
        "SELECT * FROM dated_list_scans WHERE channel=? AND day=? AND fingerprint=?", query).fetchone()


def page_records(db, query, page):
    row = db.execute("""SELECT records FROM dated_list_pages
        WHERE channel=? AND day=? AND fingerprint=? AND page=?""", (*query, page)).fetchone()
    return json.loads(row["records"]) if row else []


def apply_pages(db, query, day, scan, channel, enqueue, on_close, live_job):
    key, day_text, query_hash = query
    generation = scan["generation"]
    confirmed = scan["confirmed_page"]
    jobs = db.execute("""SELECT j.*,d.generation,d.applied_page,d.covered_until
        FROM backfill_jobs j LEFT JOIN dated_job_days d
          ON d.job_id=j.id AND d.day=? AND d.fingerprint=?
        WHERE j.channel=? AND j.upper_bound>=? AND j.lower_bound<?
        ORDER BY j.id""", (day_text, query_hash, key, stamp(day_start(day)),
                           stamp(day_start(day + timedelta(days=1))))).fetchall()
    if not jobs:
        return 0
    pending = [(job, job["applied_page"] if job["generation"] == generation else 0, *window(job))
               for job in jobs]
    candidates = {}
    for page in range(min(applied for _, applied, _, _ in pending) + 1, confirmed + 1):
        for row in page_records(db, query, page):
            published = datetime.fromisoformat(row["published"])
            matching = [job for job, applied, lower, upper in pending
                        if applied < page and lower <= published <= upper]
            if matching and (item := dated_procurement_candidate(row, channel)):
                # Apply all windows together before a detail worker can see the result.
                candidates[item["url"]] = (
                    item, 0 if any(job_identity(job) == live_job or job_identity(job) in LIVE_JOBS
                                   for job in matching) else 1,
                    all(job["silent"] for job in matching))
    first_found = stamp()
    groups = {}
    for item, priority, silent in candidates.values():
        groups.setdefault((priority, silent), []).append(item)
    for (priority, silent), items in groups.items():
        enqueue(db, key, items, first_found, priority, silent=silent)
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
    return sum(priority == 0 for _, priority, _ in candidates.values())


class ListChanged(ValueError):
    pass


async def advance(fetcher, key, channel, day, *, enqueue, on_close, write_state, live_job=None,
                  refresh=False, through=None):
    """Read at most one new page. Page data and all resulting changes commit together."""
    query = (key, day.isoformat(), fingerprint(channel))
    lock = LOCKS.setdefault(query, asyncio.Lock())
    purpose = "latest" if live_job is not None else "backfill"
    async with lock:
        with connection() as db:
            saved = scan_state(db, query)
            confirmed = saved["confirmed_page"] if saved else 0
            head = page_records(db, query, 1) if confirmed else []
            tail = page_records(db, query, confirmed) if confirmed > 1 else head
        started = stamp()
        if saved and saved["next_try"] > started and live_job is None:
            return None, saved["error"], saved["next_try"]

        last_read = None

        async def read(page, action):
            nonlocal last_read
            check_collection(fetcher)
            try:
                response = await dated_procurement_page(
                    fetcher, channel, page - 1, day_start(day), day_end(day), with_total=True)
                last_read = stamp()
                return response
            finally:
                LOG.info("政采列表请求 %s %s %s page=%s %s %s",
                         key, query[1], query[2][:12], page, purpose, action)

        def verify(actual, expected):
            if actual[2] != saved["total"] or anchor(actual[0]) != anchor(expected):
                raise ListChanged("列表锚点或总数变化，待重新校验")

        new_page = None
        refreshed = False
        complete = bool(confirmed and saved["complete"])
        reset = False
        checked = False
        try:
            if not confirmed:
                records, complete, total = await read(1, "new")
                new_page = 1
            elif refresh or (complete and through and datetime.fromisoformat(saved["observed_at"]) < through):
                actual = await read(1, "head")
                checked = True
                if actual[2] != saved["total"] or anchor(actual[0]) != anchor(head):
                    records, complete, total = actual
                    new_page = 1
                    reset = True
                elif complete and through and datetime.fromisoformat(saved["observed_at"]) < through:
                    if confirmed > 1:
                        verify(await read(confirmed, "tail"), tail)
                    refreshed = True
            elif not complete:
                verify(await read(confirmed, "anchor"), tail)
                records, complete, total = await read(confirmed + 1, "new")
                if total != saved["total"] or not records:
                    raise ListChanged("列表总数变化或续页为空，待重新校验")
                new_page = confirmed + 1
                if complete:
                    verify(await read(1, "finish"), head)

            check_collection(fetcher)
            with connection() as db:
                db.execute("BEGIN IMMEDIATE")
                if new_page and new_page > 1:
                    seen = {row["url"] for page in db.execute("""SELECT records FROM dated_list_pages
                        WHERE channel=? AND day=? AND fingerprint=?""", query) for row in json.loads(page["records"])}
                    if seen.intersection(row["url"] for row in records):
                        raise ListChanged("列表续页重复返回公告，待重新校验")
                finished = stamp()
                if new_page == 1:
                    db.execute("DELETE FROM dated_list_pages WHERE channel=? AND day=? AND fingerprint=?", query)
                    db.execute("""INSERT INTO dated_list_scans(channel,day,fingerprint,generation,observed_at,
                        confirmed_page,total,complete,last_read) VALUES(?,?,?,?,?,1,?,?,?)
                        ON CONFLICT(channel,day,fingerprint) DO UPDATE SET
                        generation=excluded.generation,observed_at=excluded.observed_at,confirmed_page=1,
                        total=excluded.total,complete=excluded.complete,last_read=excluded.last_read""",
                               (*query, (saved["generation"] if saved else 0) + 1, started, total, complete, finished))
                elif new_page:
                    db.execute("""UPDATE dated_list_scans SET confirmed_page=?,complete=?,last_read=?
                        WHERE channel=? AND day=? AND fingerprint=?""", (new_page, complete, finished, *query))
                elif checked:
                    db.execute("""UPDATE dated_list_scans SET last_read=?,observed_at=?
                        WHERE channel=? AND day=? AND fingerprint=?""",
                               (finished, started if refreshed else saved["observed_at"], *query))
                if new_page:
                    db.execute("INSERT INTO dated_list_pages VALUES(?,?,?,?,?)", (*query, new_page, encode(records)))
                if new_page or checked:
                    db.execute("""UPDATE dated_list_scans SET next_try='',error='',failures=0
                        WHERE channel=? AND day=? AND fingerprint=?""", query)
                scan = scan_state(db, query)
                if scan["complete"] and (new_page or refreshed):
                    observed = min(day_end(day), datetime.fromisoformat(scan["observed_at"]))
                    last = records if new_page else tail
                    db.execute("""INSERT OR IGNORE INTO dated_list_coverage VALUES(?,?,?,?,?,?,?,?,?)""",
                               (*query, scan["generation"], format_bound(day_start(day)), format_bound(observed),
                                scan["confirmed_page"], finished, "empty" if not last else "last_page"))
                count = apply_pages(db, query, day, scan, channel, enqueue, on_close, live_job)
                if new_page or checked:
                    update = {"last_list" if live_job is not None else "last_backfill_list": finished}
                    if new_page and live_job is None:
                        update["last_backfill_progress"] = dict(
                            date=query[1], page=new_page, time=finished, restarted=reset)
                    write_state(db, key, update)
                return (scan["confirmed_page"], count), "", ""
        except CollectionPaused:
            raise
        except Exception as exc:
            check_collection(fetcher)
            error = str(exc)[:220] or type(exc).__name__
            failures = (saved["failures"] if saved else 0) + 1
            retry = stamp(now() + timedelta(seconds=min(60 * 2 ** min(failures - 1, 6), 3600)))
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
                if isinstance(exc, ListChanged):
                    db.execute("DELETE FROM dated_list_pages WHERE channel=? AND day=? AND fingerprint=?", query)
                    db.execute("""UPDATE dated_list_scans SET confirmed_page=0,complete=0
                        WHERE channel=? AND day=? AND fingerprint=?""", query)
            return None, error, retry
