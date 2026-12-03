"""Persistent evidence for dated lists and their detail pipeline."""

import json
from datetime import datetime
from hashlib import sha256
from urllib.parse import parse_qs, urlsplit

from storage import TZ, encode, stamp

VERSION = "list-coverage-audit-v1"
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS dated_scan_rounds(
        channel TEXT NOT NULL, day TEXT NOT NULL, fingerprint TEXT NOT NULL, generation INTEGER NOT NULL,
        started_at TEXT NOT NULL, ended_at TEXT, confirmed_page INTEGER NOT NULL, reported_total INTEGER NOT NULL,
        result TEXT NOT NULL, membership_at TEXT, sweep_started TEXT, next_middle INTEGER NOT NULL DEFAULT 2,
        PRIMARY KEY(channel,day,fingerprint,generation))""",
    """CREATE TABLE IF NOT EXISTS dated_scan_attempts(
        id INTEGER PRIMARY KEY, channel TEXT NOT NULL, day TEXT NOT NULL, fingerprint TEXT NOT NULL,
        generation INTEGER NOT NULL, started_at TEXT NOT NULL, ended_at TEXT NOT NULL,
        result TEXT NOT NULL, checks TEXT NOT NULL, error TEXT NOT NULL)""",
    """CREATE INDEX IF NOT EXISTS dated_scan_attempts_query
        ON dated_scan_attempts(channel,day,fingerprint,id DESC)""",
    """CREATE TABLE IF NOT EXISTS dated_coverage_invalidations(
        channel TEXT NOT NULL, day TEXT NOT NULL, fingerprint TEXT NOT NULL, generation INTEGER NOT NULL,
        lower_bound TEXT NOT NULL, upper_bound TEXT NOT NULL, detected_at TEXT NOT NULL, reason TEXT NOT NULL,
        replacement_generation INTEGER,
        PRIMARY KEY(channel,day,fingerprint,generation))""",
    """CREATE TABLE IF NOT EXISTS dated_scan_notices(
        channel TEXT NOT NULL, day TEXT NOT NULL, fingerprint TEXT NOT NULL, generation INTEGER NOT NULL,
        article_id TEXT NOT NULL, published TEXT NOT NULL, url TEXT NOT NULL,
        PRIMARY KEY(channel,day,fingerprint,generation,article_id))""",
    """CREATE TABLE IF NOT EXISTS dated_notice_processing(
        channel TEXT NOT NULL, url TEXT NOT NULL, published TEXT NOT NULL, resolved_url TEXT NOT NULL,
        fetched_at TEXT NOT NULL, attachment_manifest TEXT NOT NULL, attachment_state TEXT NOT NULL,
        attachment_evidence TEXT NOT NULL, updated_at TEXT NOT NULL,
        PRIMARY KEY(channel,url,published))""",
)


def has_version(db):
    return bool(db.execute("SELECT 1 FROM sqlite_schema WHERE name='schema_migrations'").fetchone() and
                db.execute("SELECT 1 FROM schema_migrations WHERE version=?", (VERSION,)).fetchone())


def create_schema(db):
    for statement in SCHEMA:
        db.execute(statement)


def record_version(db):
    db.execute("CREATE TABLE IF NOT EXISTS schema_migrations(version TEXT PRIMARY KEY, applied_at TEXT NOT NULL)")
    db.execute("INSERT OR IGNORE INTO schema_migrations VALUES(?,?)", (VERSION, stamp()))


def digest(value):
    return sha256(encode(value).encode()).hexdigest()


def attempt(db, query, generation, started, finished, result, checks, error=""):
    return db.execute("""INSERT INTO dated_scan_attempts(channel,day,fingerprint,generation,started_at,
        ended_at,result,checks,error) VALUES(?,?,?,?,?,?,?,?,?)""",
               (*query, generation, started, finished, result, encode(checks), error)).lastrowid


RECHECK_PENDING_SQL = """a.result IN ('rechecking','rechecked')
    AND julianday(a.started_at)<=julianday(?)
    AND (a.result='rechecking' OR julianday(a.ended_at)>julianday(?))"""


def pending_recheck(db, query, cutoff):
    return db.execute(f"""SELECT a.id FROM dated_scan_attempts a
        WHERE a.channel=? AND a.day=? AND a.fingerprint=? AND {RECHECK_PENDING_SQL}
        ORDER BY a.id DESC LIMIT 1""", (*query, cutoff, cutoff)).fetchone()


def close_recheck(db, identifier, finished):
    if identifier is not None:
        db.execute("""UPDATE dated_scan_attempts SET result='rechecked',ended_at=?
            WHERE id=? AND result='rechecking'""", (finished, identifier))


def save_round(db, query, scan):
    if not scan or not scan["generation"]:
        return
    db.execute("""INSERT INTO dated_scan_rounds(channel,day,fingerprint,generation,started_at,ended_at,
        confirmed_page,reported_total,result) VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(channel,day,fingerprint,generation) DO UPDATE SET
        ended_at=coalesce(dated_scan_rounds.ended_at,excluded.ended_at),
        confirmed_page=excluded.confirmed_page,reported_total=excluded.reported_total,result=excluded.result""",
               (*query, scan["generation"], scan["observed_at"], scan["last_read"] if scan["complete"] else None,
                scan["confirmed_page"], scan["total"], "complete" if scan["complete"] else "scanning"))


def invalidate(db, query, generation, detected_at, reason, retry, *, preserve_current=False):
    affected = db.execute("""SELECT c.generation,min(c.lower_bound),max(c.upper_bound)
        FROM dated_list_coverage c WHERE c.channel=? AND c.day=? AND c.fingerprint=? AND NOT EXISTS (
            SELECT 1 FROM dated_coverage_invalidations i WHERE i.channel=c.channel AND i.day=c.day
            AND i.fingerprint=c.fingerprint AND i.generation=c.generation)
        AND (?=0 OR c.generation<>?) GROUP BY c.generation""",
                       (*query, preserve_current, generation)).fetchall()
    if not preserve_current:
        db.execute("""UPDATE dated_scan_rounds SET result='invalidated',ended_at=coalesce(ended_at,?)
            WHERE channel=? AND day=? AND fingerprint=? AND generation=?""", (detected_at, *query, generation))
    db.execute("""UPDATE dated_job_days SET applied_page=0,covered_until=NULL
        WHERE day=? AND fingerprint=? AND job_id IN (SELECT id FROM backfill_jobs WHERE channel=?)""",
               (query[1], query[2], query[0]))
    db.execute("DELETE FROM dated_list_pages WHERE channel=? AND day=? AND fingerprint=?", query)
    db.execute("""UPDATE dated_list_scans SET confirmed_page=0,complete=0
        WHERE channel=? AND day=? AND fingerprint=?""", query)
    if not affected:
        return
    db.executemany("""INSERT INTO dated_coverage_invalidations VALUES(?,?,?,?,?,?,?,?,NULL)""",
                   ((*query, old, lower, upper, detected_at, reason) for old, lower, upper in affected))
    db.executemany("""UPDATE dated_scan_rounds SET result='invalidated' WHERE
        channel=? AND day=? AND fingerprint=? AND generation=?""", ((*query, old) for old, _, _ in affected))
    # A live or ordinary window with the same boundaries is already suitable.
    db.execute("""INSERT OR IGNORE INTO backfill_jobs(channel,lower_bound,upper_bound,silent,cursor,next_try,error)
        VALUES(?,?,?,1,?,?,?)""", (query[0], min(row[1] for row in affected), max(row[2] for row in affected),
                                  encode(dict(coverage_repair=query[2])), retry, reason))


def replacement(db, query, generation):
    db.execute("""UPDATE dated_coverage_invalidations SET replacement_generation=?
        WHERE channel=? AND day=? AND fingerprint=? AND (replacement_generation IS NULL OR
        EXISTS (SELECT 1 FROM dated_scan_rounds r WHERE r.channel=dated_coverage_invalidations.channel
          AND r.day=dated_coverage_invalidations.day AND r.fingerprint=dated_coverage_invalidations.fingerprint
          AND r.generation=replacement_generation AND r.result='invalidated'))""", (generation, *query))


def source_id(url):
    return parse_qs(urlsplit(url).query).get("articleId", [url])[0]


def snapshot_membership(db, query, generation, completed, candidates):
    db.executemany("""INSERT OR IGNORE INTO dated_scan_notices VALUES(?,?,?,?,?,?,?)""",
                   ((*query, generation, source_id(row["url"]), row["published"], row["url"])
                    for row in candidates))
    db.execute("""UPDATE dated_scan_rounds SET membership_at=coalesce(membership_at,?)
        WHERE channel=? AND day=? AND fingerprint=? AND generation=?""", (completed, *query, generation))


def processing(db, channel, row, item, attachment_state, evidence=None):
    if not row.get("published"):
        return
    db.execute("""INSERT INTO dated_notice_processing VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(channel,url,published) DO UPDATE SET resolved_url=excluded.resolved_url,
        fetched_at=excluded.fetched_at,attachment_manifest=excluded.attachment_manifest,
        attachment_state=excluded.attachment_state,attachment_evidence=excluded.attachment_evidence,
        updated_at=excluded.updated_at""",
               (channel, row["url"], row["published"], item["url"], item["fetched_at"],
                attachment_manifest(item), attachment_state, encode(evidence or []), stamp()))


def attachment_manifest(item):
    return digest(sorted(set(item.get("attachments") or [])))


def attachment_outcome(evidence, retry):
    if retry:
        return "retrying"
    if not evidence:
        return "unknown"
    readable = sum(entry["result"] == "readable" for entry in evidence)
    if readable == len(evidence):
        return "success"
    return "partial" if readable else "failed"


def processing_counts(db, channel, source, members, after_article=None):
    body = dict.fromkeys(("ingested", "pending", "retrying", "failed", "unknown"), 0)
    attachments = dict.fromkeys(("not_needed", "pending", "retrying", "success", "partial", "failed", "unknown"), 0)
    fields = dict.fromkeys(("body_not_ingested", "release_unknown", "key_fields_ready", "key_fields_missing"), 0)
    items = []
    for member in sorted(members, key=lambda row: row["article_id"]):
        url, published = member["url"], member["published"]
        outcome = db.execute("""SELECT * FROM dated_notice_processing WHERE channel=? AND url=? AND published=?""",
                             (channel, url, published)).fetchone()
        resolved = outcome["resolved_url"] if outcome else url
        notice = db.execute("SELECT data FROM notices WHERE source=? AND url=?", (source, resolved)).fetchone()
        item = json.loads(notice["data"]) if notice else {}
        job = db.execute("SELECT data,attempts FROM detail_jobs WHERE channel=? AND url=?", (channel, url)).fetchone()
        queued = json.loads(job["data"]) if job else {}
        same_job = queued.get("published") == published and not queued.get("attachment_check")
        current_release = item.get("published") == published or (
            outcome and item.get("fetched_at") == outcome["fetched_at"] and
            outcome["attachment_manifest"] == attachment_manifest(item))
        ingested = bool(outcome or (notice and current_release))
        body_status = "ingested" if ingested else ("retrying" if job["attempts"] else "pending") if same_job else "unknown"
        body[body_status] += 1
        field_status = (
            "body_not_ingested" if not ingested else
            "release_unknown" if not current_release or not item else
            "key_fields_missing" if any(item.get(key) in (None, "") for key in ("budget", "buyer", "deadline"))
            else "key_fields_ready")
        fields[field_status] += 1
        attachment_status = attachment_status_for(outcome, item, job, queued, current_release) if ingested else None
        if attachment_status:
            attachments[attachment_status] += 1
        if len(items) < 26 and (after_article is None or member["article_id"] > after_article):
            items.append(dict(article_id=member["article_id"], published=published, url=url, body=body_status,
                              attachment=attachment_status, fields=field_status))
    return dict(expected=len(members), body=body, attachments=attachments, fields=fields, items=items[:25],
                next_article=items[24]["article_id"] if len(items) > 25 else None)


def attachment_status_for(outcome, item, job, queued, current_release):
    if (current_release and queued.get("attachment_check") and queued.get("fetched_at") and
            queued["fetched_at"] == item.get("fetched_at") and queued.get("published") == item.get("published")):
        return "retrying" if job["attempts"] else "pending"
    if outcome and outcome["attachment_state"] not in ("pending", "retrying"):
        return outcome["attachment_state"]
    return "unknown"


def round_members(db, query, generation, start, end):
    for row in db.execute("""SELECT * FROM dated_scan_notices
        WHERE channel=? AND day=? AND fingerprint=? AND generation=?""", (*query, generation)):
        publication = datetime.fromisoformat(row["published"]).astimezone(TZ)
        if start <= publication < end:
            yield row


def page(db, table, key, query, before, limit):
    cursor = f" AND {key}<?" if before is not None else ""
    args = (*query, before, limit + 1) if before is not None else (*query, limit + 1)
    rows = db.execute(f"""SELECT * FROM {table} WHERE channel=? AND day=? AND fingerprint=?
        {cursor} ORDER BY {key} DESC LIMIT ?""", args).fetchall()
    return [dict(row) for row in rows[:limit]], rows[limit - 1][key] if len(rows) > limit else None
