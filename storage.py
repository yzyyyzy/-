import base64
import hashlib
import json
import re
import sqlite3
import unicodedata
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import runtime_observation as observation

ROOT = Path(__file__).resolve().parent
DB = ROOT / "data" / "notices.sqlite3"
TZ = timezone(timedelta(hours=8))
KINDS = ["招标", "竞争性磋商", "询价", "采购意向", "更正", "终止"]
REGIONS = ["浙江", "福建", "上海"]
DEFAULT = dict(include=["消防", "应急", "应急装备", "应急救援", "智慧消防", "消防器材", "应急物资", "无人机"],
               exclude=[], mode="any", regions=REGIONS, kinds=KINDS, content="", buyer="",
               minimum=None, maximum=None, unknown_budget=True, unknown_buyer=False, nationwide=False)
FIELDS = {"budget": "预算", "deadline": "递交截止", "content": "采购内容", "status": "状态", "kind": "公告阶段",
          "ceiling": "最高限价", "package_budgets": "分包金额"}
TIMES = ("registration_deadline", "document_deadline", "opening_at")
TRACED_FIELDS = ("budget", "deadline", "ceiling", "package_budgets", *TIMES)
AMOUNT_FIELDS = ("budget", "ceiling", "package_budgets")
REMINDER_HOLD_PREFIX = "截止预警暂缓 "


def now():
    return datetime.now(TZ)


def stamp(value=None):
    return (value or now()).isoformat(timespec="seconds")


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def norm(value):
    return re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", str(value or "")).lower())


@contextmanager
def connection(path=None, *, read_only=False):
    path = path or DB
    if read_only:
        db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=15)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    if not read_only:
        observation.transaction_started(db)
    try:
        yield db
        db.commit()
        observation.transaction_finished(db, True)
    except BaseException:
        db.rollback()
        raise
    finally:
        observation.transaction_finished(db, False)
        db.close()


def initialize(path=None, *, audit=True):
    with connection(path) as db:
        db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS rules(id INTEGER PRIMARY KEY CHECK(id=1), data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS projects(id INTEGER PRIMARY KEY, identity TEXT UNIQUE NOT NULL,
          data TEXT NOT NULL, subscribed INTEGER NOT NULL, first_seen TEXT NOT NULL, updated TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS notices(url TEXT PRIMARY KEY, project_id INTEGER NOT NULL REFERENCES projects(id),
          source TEXT NOT NULL, fingerprint TEXT NOT NULL, data TEXT NOT NULL, first_seen TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS versions(id INTEGER PRIMARY KEY, project_id INTEGER NOT NULL REFERENCES projects(id),
          url TEXT NOT NULL, data TEXT NOT NULL, time TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, project_id INTEGER NOT NULL,
          kind TEXT NOT NULL, data TEXT NOT NULL, time TEXT NOT NULL, event_key TEXT UNIQUE);
        CREATE TABLE IF NOT EXISTS deliveries(event_id INTEGER NOT NULL REFERENCES events(id), channel TEXT NOT NULL,
          attempts INTEGER NOT NULL DEFAULT 0, next_try TEXT NOT NULL, sent TEXT, error TEXT,
          PRIMARY KEY(event_id,channel));
        CREATE TABLE IF NOT EXISTS channels(id TEXT PRIMARY KEY, data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS fujian_link_reviews(
          url TEXT PRIMARY KEY, old_project_id INTEGER NOT NULL, correct_url TEXT,
          correct_project_id INTEGER, reason TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS detail_jobs(
          channel TEXT NOT NULL, url TEXT NOT NULL, data TEXT NOT NULL, priority INTEGER NOT NULL,
          first_found TEXT NOT NULL, next_try TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, error TEXT,
          PRIMARY KEY(channel,url));
        CREATE TABLE IF NOT EXISTS backfill_jobs(
          id INTEGER PRIMARY KEY, channel TEXT NOT NULL, lower_bound TEXT NOT NULL, upper_bound TEXT NOT NULL,
          silent INTEGER NOT NULL, cursor TEXT NOT NULL, next_try TEXT NOT NULL, error TEXT,
          UNIQUE(channel,lower_bound,upper_bound));
        CREATE INDEX IF NOT EXISTS notices_project ON notices(project_id);
        CREATE INDEX IF NOT EXISTS versions_project ON versions(project_id);
        CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(sent,next_try);
        CREATE INDEX IF NOT EXISTS detail_jobs_due ON detail_jobs(priority,next_try);
        CREATE INDEX IF NOT EXISTS backfill_jobs_due ON backfill_jobs(next_try);
        CREATE TABLE IF NOT EXISTS dated_list_scans(
          channel TEXT NOT NULL, day TEXT NOT NULL, fingerprint TEXT NOT NULL,
          generation INTEGER NOT NULL, observed_at TEXT NOT NULL, confirmed_page INTEGER NOT NULL DEFAULT 0,
          total INTEGER NOT NULL, complete INTEGER NOT NULL DEFAULT 0,
          last_read TEXT NOT NULL, next_try TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
          failures INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY(channel,day,fingerprint));
        CREATE TABLE IF NOT EXISTS dated_list_pages(
          channel TEXT NOT NULL, day TEXT NOT NULL, fingerprint TEXT NOT NULL,
          page INTEGER NOT NULL, records TEXT NOT NULL,
          PRIMARY KEY(channel,day,fingerprint,page),
          FOREIGN KEY(channel,day,fingerprint) REFERENCES dated_list_scans(channel,day,fingerprint));
        CREATE TABLE IF NOT EXISTS dated_job_days(
          job_id INTEGER NOT NULL REFERENCES backfill_jobs(id) ON DELETE CASCADE,
          day TEXT NOT NULL, fingerprint TEXT NOT NULL, generation INTEGER NOT NULL,
          applied_page INTEGER NOT NULL, covered_until TEXT,
          PRIMARY KEY(job_id,day,fingerprint));
        CREATE TABLE IF NOT EXISTS dated_list_coverage(
          channel TEXT NOT NULL, day TEXT NOT NULL, fingerprint TEXT NOT NULL,
          generation INTEGER NOT NULL, lower_bound TEXT NOT NULL, upper_bound TEXT NOT NULL,
          confirmed_page INTEGER NOT NULL, completed_at TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(channel,day,fingerprint,generation,upper_bound));
        CREATE INDEX IF NOT EXISTS dated_list_coverage_recent ON dated_list_coverage(channel,completed_at DESC);
        CREATE TABLE IF NOT EXISTS source_verifications(
          id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, channel TEXT NOT NULL,
          detected_at TEXT NOT NULL, opened_at TEXT, recovered_at TEXT, latest_checked_at TEXT,
          reminder_next_try TEXT NOT NULL, reminder_attempts INTEGER NOT NULL DEFAULT 0,
          reminder_sent_at TEXT, reminder_cancelled_at TEXT, reminder_error TEXT);
        CREATE UNIQUE INDEX IF NOT EXISTS source_verifications_active_channel
          ON source_verifications(source,channel) WHERE recovered_at IS NULL;
        CREATE TABLE IF NOT EXISTS source_verification_confirmations(
          verification_id INTEGER PRIMARY KEY REFERENCES source_verifications(id),
          next_try TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, sent_at TEXT, error TEXT);
        CREATE TABLE IF NOT EXISTS source_verification_manual_evidence(
          verification_id INTEGER PRIMARY KEY REFERENCES source_verifications(id),
          submitted_at TEXT NOT NULL);
        """)
        if audit:
            from coverage_audit import create_schema
            create_schema(db)
        db.execute("INSERT OR IGNORE INTO rules VALUES(1,?)", (encode(DEFAULT),))


def rule(db):
    saved = json.loads(db.execute("SELECT data FROM rules WHERE id=1").fetchone()[0])
    return {"unknown_buyer": False, **saved}


def review_fujian_link(db, url, correct_url=None):
    existing = db.execute("SELECT * FROM fujian_link_reviews WHERE url=?", (url,)).fetchone()
    if existing and existing["correct_url"] == correct_url:
        return
    bad = db.execute("SELECT project_id,source FROM notices WHERE url=?", (url,)).fetchone()
    if not bad or bad["source"] != "fj-gg":
        raise ValueError("找不到待修复的福建来源记录")
    old_id = bad["project_id"]
    target_id = None
    if correct_url:
        good = db.execute("SELECT project_id,source FROM notices WHERE url=?", (correct_url,)).fetchone()
        if url == correct_url or not good or good["source"] != "fj-gg":
            raise ValueError("缺少已核实的福建原文记录")
        target_id = good["project_id"]
    reason = "福建交易公告原文无效" if correct_url else "福建交易公告原文待核"
    db.execute("""INSERT INTO fujian_link_reviews VALUES(?,?,?,?,?)
                  ON CONFLICT(url) DO UPDATE SET correct_url=excluded.correct_url,
                  correct_project_id=excluded.correct_project_id,reason=excluded.reason""",
               (url, old_id, correct_url, target_id, reason))
    db.execute("""UPDATE deliveries SET sent=?,error=? WHERE sent IS NULL AND event_id IN
                  (SELECT id FROM events WHERE coalesce(json_extract(data,'$.source_url'),
                   json_extract(data,'$.url'))=?)""", (stamp(), "已取消，" + reason, url))
    if not correct_url:
        db.execute("""UPDATE projects SET data=json_set(data,'$.link_review',?)
                      WHERE id=? AND json_extract(data,'$.url')=?""", (reason, old_id, url))
        return
    db.execute("DELETE FROM notices WHERE url=?", (url,))
    db.execute("DELETE FROM detail_jobs WHERE url=?", (url,))
    if target_id == old_id:
        return
    if db.execute("SELECT 1 FROM notices WHERE project_id=?", (old_id,)).fetchone():
        raise ValueError("旧项目有其他来源，需单独核实项目归并")
    for table in ("versions", "events"):
        db.execute(f"UPDATE {table} SET project_id=? WHERE project_id=?", (target_id, old_id))
    db.execute("DELETE FROM projects WHERE id=?", (old_id,))


def matches(item, criteria):
    text = norm(f"{item.get('title', '')} {item.get('content', '')}")
    included = [norm(word) in text for word in criteria["include"] if norm(word)]
    if included and not (all(included) if criteria["mode"] == "all" else any(included)):
        return False
    if any(norm(word) in text for word in criteria["exclude"] if norm(word)):
        return False
    region = item.get("region")
    if criteria["regions"] and region not in criteria["regions"]:
        if not (criteria["nationwide"] and region == "全国"):
            return False
    if criteria["kinds"] and item.get("kind") not in criteria["kinds"]:
        return False
    if norm(criteria["content"]) not in norm(item.get("content")):
        return False
    buyer = norm(item.get("buyer"))
    if norm(criteria["buyer"]) not in buyer and (buyer or not criteria.get("unknown_buyer", False)):
        return False
    budget = item.get("budget")
    if budget is None:
        return criteria["unknown_budget"]
    return ((criteria["minimum"] is None or budget >= criteria["minimum"]) and
            (criteria["maximum"] is None or budget <= criteria["maximum"]))


def shanghai_soe_notice_url(url):
    # Recognize only the official list navigation context observed on this route.
    match = re.fullmatch(
        r"(https://ljsca\.shggzy\.com/gqcgzbgg/[0-9]+)"
        r"(?:\?(?:cExt=([A-Za-z0-9_-]{1,128}\.[A-Za-z0-9_-]{1,512}\.[A-Za-z0-9_-]{43})(?:&isIndex=)?"
        r"|isIndex=&cExt=([A-Za-z0-9_-]{1,128}\.[A-Za-z0-9_-]{1,512}\.[A-Za-z0-9_-]{43})))?",
        url,
    )
    if not match:
        return None
    token = match[2] or match[3]
    if token is None:
        return match[1]
    try:
        header, context = (
            json.loads(base64.urlsafe_b64decode(value + "=" * (-len(value) % 4)), object_pairs_hook=tuple)
            for value in token.split(".")[:2]
        )
    except (ValueError, UnicodeError):
        return None
    if header != (("alg", "HS256"),) or not isinstance(context, tuple) or len(context) != 3:
        return None
    if not all(isinstance(field, tuple) and len(field) == 2 and isinstance(field[0], str) for field in context):
        return None
    fields = dict(context)
    if (fields.keys() == {"path", "pageNo", "exp"} and fields["path"] == "/search/queryContents.jhtml"
            and type(fields["pageNo"]) is int and fields["pageNo"] > 0
            and type(fields["exp"]) is int and fields["exp"] > 0):
        return match[1]
    return None


def emit(db, project_id, kind, data, destinations, key=None):
    time = stamp()
    source_url = data.get("source_url")
    if kind == "新标讯" and source_url:
        soe = shanghai_soe_notice_url(source_url)
        if soe:
            historical = db.execute("""SELECT json_extract(data,'$.source_url'),event_key FROM events
                WHERE kind IN ('新标讯','采购阶段更新')
                  AND (json_extract(data,'$.source_url') GLOB ? OR event_key GLOB ?)""",
                                    (soe + "[?]*", "notice:first:" + soe + "[?]*"))
            for previous_url, previous_key in historical:
                if (shanghai_soe_notice_url(previous_url or "") == soe
                        or shanghai_soe_notice_url((previous_key or "").removeprefix("notice:first:")) == soe):
                    return
        # Shanghai's list and detail queue already recognize this numeric path.
        shanghai = re.fullmatch(r"(https?://ljsca\.shggzy\.com/jyxxzcgg/[0-9]+)(?:\?[^#]*)?", source_url)
        notice_url = shanghai[1] if shanghai else soe or source_url
        key = "notice:first:" + notice_url
        variants = notice_url + "[?]*" if shanghai else None
        cursor = db.execute("""INSERT OR IGNORE INTO events(project_id,kind,data,time,event_key)
            SELECT ?,?,?,?,? WHERE NOT EXISTS (
                SELECT 1 FROM events WHERE kind IN ('新标讯','采购阶段更新')
                  AND (json_extract(data,'$.source_url')=? OR json_extract(data,'$.source_url') GLOB ?)
            )""", (project_id, kind, encode(data), time, key, notice_url, variants))
    else:
        cursor = db.execute("INSERT OR IGNORE INTO events(project_id,kind,data,time,event_key) VALUES(?,?,?,?,?)",
                            (project_id, kind, encode(data), time, key))
    if cursor.rowcount:
        db.executemany("INSERT INTO deliveries(event_id,channel,next_try) VALUES(?,?,?)",
                       [(cursor.lastrowid, channel, time) for channel in destinations])


def identity(item):
    buyer = norm(item.get("buyer"))
    number = norm(item.get("number"))
    package = norm(item.get("package"))
    if buyer and number:
        stage = "intent" if item["kind"] == "采购意向" else "procurement"
        return encode([stage, buyer, number, package])
    if buyer and item.get("region") and item.get("published"):
        return encode(["repost", buyer, item["region"], norm(item["title"]),
                       item["published"][:10], package])
    return item["url"]


def package_values(items):
    return {norm(row["package"]): [row.get("amount"), row.get("ceiling")] for row in items or []}


def semantic(field, value):
    if field == "package_budgets":
        return package_values(value)
    if field in ("content", "correction"):
        return norm(value)
    return value


def merge_evidence(merged, item, field):
    proof = item.get("evidence", {}).get(field)
    if proof:
        merged.setdefault("evidence", {})[field] = proof


def publication_order(item, prior):
    if not item.get("published") or not prior.get("published"):
        return None
    incoming, current = item["published"], prior["published"]
    if "date" in (item.get("published_precision"), prior.get("published_precision")):
        incoming, current = incoming[:10], current[:10]
    return (incoming > current) - (incoming < current)


def record_amount_revision(merged, item, field):
    proof = dict(merged["evidence"].get(field, {}))
    proof["pending_revision"] = dict(
        status="版本先后待核", value=item[field], url=item["url"], published=item.get("published"),
        published_precision=item.get("published_precision"),
        evidence=item.get("evidence", {}).get(field))
    merged["evidence"][field] = proof


def confirms_amount_scope(field, item, pending):
    if field != "package_budgets":
        return item.get(field) is not None
    incoming = package_values(item.get(field))
    return all(value is None or incoming.get(package, (None, None))[index] is not None
               for package, values in package_values(pending["value"]).items()
               for index, value in enumerate(values))


def deadline_value(item):
    proof = item.get("evidence", {}).get("deadline", {})
    return item.get("deadline") or (proof.get("date") if proof.get("status") == "仅日期" else None)


def restore_held_deadline(item):
    hold = item.get("evidence", {}).get("deadline_hold")
    return dict(item, deadline=hold["deadline"]) if hold else item


def apply_deadline_review(prior, merged, item, trusted_revision, enrichment):
    evidence = merged.setdefault("evidence", {})
    previous = prior.get("evidence", {})
    hold = previous.get("deadline_hold", {})
    conflict = hold.get("conflict")
    proof = item.get("evidence", {}).get("deadline", {})
    previous_deadline = prior.get("deadline")
    date_only = proof.get("status") == "仅日期"
    if trusted_revision and date_only and previous_deadline and proof.get("date") != previous_deadline[:10]:
        evidence["last_trusted_deadline"] = {
            "deadline": previous_deadline, "evidence": previous.get("deadline")}
        merged["deadline"] = None
        evidence["deadline"] = proof
        conflict = None
    elif trusted_revision and "不一致" in proof.get("status", ""):
        conflict = dict(evidence=proof, url=item["url"], published=item.get("published"))
        merged["deadline"] = previous_deadline
        if "deadline" in previous:
            evidence["deadline"] = previous["deadline"]
    elif item.get("deadline") and (trusted_revision or (
            enrichment and conflict and item["url"] == conflict["url"]
            and item.get("published") == conflict["published"])):
        merged["deadline"] = item["deadline"]
        if proof:
            evidence["deadline"] = proof
        else:
            evidence.pop("deadline", None)
        conflict = None
    elif conflict:
        merged["deadline"] = previous_deadline
        if "deadline" in previous:
            evidence["deadline"] = previous["deadline"]
    evidence.pop("deadline_hold", None)
    if conflict or merged.get("status") == "暂停":
        evidence["deadline_hold"] = dict(deadline=merged.get("deadline"), conflict=conflict)


def merge_package_budgets(previous, incoming, *, fill_only):
    packages = {norm(row["package"]): dict(row) for row in previous or []}
    for row in incoming or []:
        package = packages.setdefault(norm(row["package"]), {"package": row["package"]})
        for key in ("amount", "ceiling"):
            if row.get(key) is not None and (not fill_only or package.get(key) is None):
                proof_key = key + "_evidence"
                if package.get(key) != row[key]:
                    package.pop(proof_key, None)
                package[key] = row[key]
                if proof_key in row:
                    package[proof_key] = row[proof_key]
    return list(packages.values())


def business_changes(previous, current):
    changes = {}
    for key in ("budget", "ceiling"):
        before, after = previous.get(key), current.get(key)
        if before is not None and after is not None and before != after:
            changes[FIELDS[key]] = [before, after]
    before, after = deadline_value(previous), deadline_value(current)
    if before and after and before != after:
        if before[:10] != after[:10] or len(before) > 10 and len(after) > 10:
            changes["递交截止"] = [before, after]
    before, after = previous.get("status") or "正常采购", current.get("status") or "正常采购"
    if before != after:
        changes["状态"] = [before, after]
    old_packages = package_values(previous.get("package_budgets"))
    before_rows, after_rows = [], []
    for row in current.get("package_budgets") or []:
        old_amount, old_ceiling = old_packages.get(norm(row["package"]), (None, None))
        before_row = {"package": row["package"]}
        after_row = dict(before_row)
        for key, before in (("amount", old_amount), ("ceiling", old_ceiling)):
            after = row.get(key)
            if before is not None and after is not None and before != after:
                before_row[key], after_row[key] = before, after
        if len(before_row) > 1:
            before_rows.append(before_row)
            after_rows.append(after_row)
    if before_rows:
        changes["分包金额"] = [before_rows, after_rows]
    return changes


def first_notice_due(item, criteria, *, silent, enrichment):
    return (item.get("pending_first_notice") == "live" and (not silent or enrichment)
            and matches(item, criteria))


def ingest(db, item, source, silent=False, destinations=(), *, enrichment=False, first_intent=None):
    if not db.in_transaction:
        db.execute("BEGIN IMMEDIATE")
    old_notice = db.execute("SELECT * FROM notices WHERE url=?", (item["url"],)).fetchone()
    pending = None
    item.pop("pending_first_notice", None)
    if old_notice:
        previous_notice = json.loads(old_notice["data"])
        if (previous_notice.get("published") == item.get("published") and
                previous_notice.get("kind") == item.get("kind") and
                all(not norm(previous_notice.get(field)) or not norm(item.get(field)) or
                    norm(previous_notice[field]) == norm(item[field]) for field in ("number", "buyer", "package"))):
            pending = previous_notice.get("pending_first_notice")
    if pending:
        if first_intent == "live":
            pending = "live"
        item["pending_first_notice"] = pending
    criteria = rule(db)
    signature = {key: semantic(key, item.get(key)) for key in
                 ("title", "buyer", "number", "package", "region", "correction", *FIELDS, *TIMES)}
    deadline_proof = item.get("evidence", {}).get("deadline", {})
    if not item.get("deadline") and deadline_proof:
        signature["deadline_date"] = deadline_proof.get("date") or deadline_proof.get("status")
    fingerprint = hashlib.sha256(encode(signature).encode()).hexdigest()
    same_notice = bool(old_notice and old_notice["fingerprint"] == fingerprint)
    if same_notice:
        project = db.execute("SELECT data,subscribed FROM projects WHERE id=?", (old_notice["project_id"],)).fetchone()
        current = json.loads(project["data"])
        order = publication_order(item, current)
        # A later publication can confirm previously withheld values without changing the notice hash.
        confirms_revision = current["url"] == item["url"] and order == 1 and any(
            current.get("evidence", {}).get(field, {}).get("pending_revision")
            and semantic(field, item.get(field)) != semantic(field, current.get(field))
            for field in AMOUNT_FIELDS)
    reconsider_deadline = same_notice and bool(current.get("evidence", {}).get("deadline_hold")) and (
        order == 1 or enrichment)
    if same_notice and not confirms_revision and not reconsider_deadline:
        if first_notice_due(item, criteria, silent=silent, enrichment=enrichment):
            item.pop("pending_first_notice", None)
            emit(db, old_notice["project_id"], "新标讯", {**item, "changes": {}, "source_url": item["url"]}, destinations)
        db.execute("UPDATE notices SET data=? WHERE url=?", (encode(item), item["url"]))
        if current["url"] == item["url"]:
            current.pop("link_review", None)
            for field in TRACED_FIELDS:
                if field == "deadline" and current.get("evidence", {}).get("deadline_hold"):
                    continue
                if field in AMOUNT_FIELDS and order == -1:
                    continue
                if semantic(field, current.get(field)) == semantic(field, item.get(field)):
                    if (field in AMOUNT_FIELDS and
                            current.get("evidence", {}).get(field, {}).get("pending_revision")):
                        if order != 1:
                            continue
                        current["evidence"][field].pop("pending_revision")
                    merge_evidence(current, item, field)
            if order == 1 or (order in (None, 0) and item.get("published_precision") == "time"
                              and current.get("published_precision") != "time"):
                current.update(published=item["published"],
                               published_precision=item.get("published_precision") or current.get("published_precision"))
            if item.get("ingested_at"):
                current["ingested_at"] = item["ingested_at"]
            db.execute("UPDATE projects SET data=? WHERE id=?", (encode(current), old_notice["project_id"]))
        return old_notice["project_id"]
    key = identity(item)
    original = old_notice
    if original is None:
        for url in item.get("related", []):
            candidate = db.execute("SELECT * FROM notices WHERE url=?", (url,)).fetchone()
            if candidate:
                prior = json.loads(candidate["data"])
                intent_transition = prior["kind"] == "采购意向" and item["kind"] not in ("采购意向", "更正", "终止")
                if (intent_transition or item["kind"] in ("更正", "终止")) and norm(prior.get("package")) == norm(item.get("package")):
                    original = candidate
                    break
    project = (db.execute("SELECT * FROM projects WHERE id=?", (original["project_id"],)).fetchone()
               if original else db.execute("SELECT * FROM projects WHERE identity=?", (key,)).fetchone())
    if project and old_notice and item.get("number") and item.get("buyer") and key != project["identity"]:
        exact = db.execute("SELECT * FROM projects WHERE identity=?", (key,)).fetchone()
        previous_item = json.loads(old_notice["data"])
        same_kind = previous_item["kind"] == item["kind"]
        if same_kind and not exact:
            db.execute("UPDATE projects SET identity=? WHERE id=?", (key, project["id"]))
        elif same_kind and exact and incomplete_identity(previous_item):
            for table in ("notices", "versions", "events"):
                db.execute(f"UPDATE {table} SET project_id=? WHERE project_id=?", (exact["id"], project["id"]))
            db.execute("DELETE FROM projects WHERE id=?", (project["id"],))
            project = exact
    time = stamp()
    current_match = matches(item, criteria)
    if project is None:
        merged = dict(item)
        merged["evidence"] = dict(item.get("evidence", {}))
        apply_deadline_review({}, merged, item, False, enrichment)
        if merged["evidence"].get("deadline_hold"):
            merged["deadline"] = None
        subscribed = current_match
        project_id = db.execute("INSERT INTO projects(identity,data,subscribed,first_seen,updated) VALUES(?,?,?,?,?)",
                                (key, encode(merged), subscribed, time, time)).lastrowid
        changes = {}
        event = None
    else:
        previous_project = json.loads(project["data"])
        prior = restore_held_deadline(previous_project)
        project_id = project["id"]
        merged = dict(prior, evidence=dict(prior.get("evidence", {})))
        if item["url"] == merged["url"]:
            merged.pop("link_review", None)
        if item.get("ingested_at"):
            merged["ingested_at"] = item["ingested_at"]
        if item.get("list_first_seen") and not merged.get("list_first_seen"):
            merged["list_first_seen"] = item["list_first_seen"]
        correction = item["kind"] in ("更正", "终止")
        stage_change = prior["kind"] == "采购意向" and item["kind"] not in ("采购意向", "更正", "终止")
        history = db.execute("SELECT 1 FROM notices WHERE project_id=? AND fingerprint=? AND url<>?",
                             (project_id, fingerprint, item["url"])).fetchone()
        order = publication_order(item, prior)
        stale = order == -1
        linked_revision = (correction or stage_change) and item["url"] != prior["url"] and (
            prior["url"] in item.get("related", ()))
        same_project_number = bool(norm(item.get("number")) and norm(item.get("buyer")) and
                                   norm(item["number"]) == norm(prior.get("number")) and
                                   norm(item["buyer"]) == norm(prior.get("buyer")) and
                                   norm(item.get("package")) == norm(prior.get("package")))
        linked_to_project = original is not None and original["url"] in item.get("related", ())
        trusted_revision = not stale and (
            (correction and linked_revision) or
            (order == 1 and (item["url"] == prior["url"] or
                             (correction and (same_project_number or linked_to_project)))))
        known_precision = item.get("published_precision") or prior.get("published_precision")
        # Legacy items lacking a precision tag retain their existing timestamp comparison.
        amount_order_unknown = not linked_revision and (order is None or (order == 0 and bool(known_precision)))
        repost = not old_notice and not correction and not stage_change and item["kind"] == prior["kind"]
        if stale and prior["kind"] in ("更正", "终止") and not correction:
            for field in ("kind", "title", "buyer", "number", "package", "region"):
                if item.get(field):
                    merged[field] = item[field]
            for field in (*TRACED_FIELDS, "content"):
                if not merged.get(field) and item.get(field):
                    merged[field] = item[field]
                    merge_evidence(merged, item, field)
        if stale and silent:
            for field in TRACED_FIELDS:
                proof = merged["evidence"].get(field)
                if not merged.get(field) and (not proof or proof.get("amount_missing")) and item.get(field):
                    merged[field] = item[field]
                    merge_evidence(merged, item, field)
        if not norm(merged.get("buyer")) and norm(item.get("buyer")):
            merged["buyer"] = item["buyer"]
        if not stale and (not history or same_notice):
            fields = (*TRACED_FIELDS, "content", "status") if correction else (
                *FIELDS, *TIMES, "title", "buyer", "number", "package", "region")
            for field in fields:
                value = item.get(field)
                if field == "package_budgets":
                    full = merge_package_budgets(prior.get(field), value, fill_only=False)
                    value = merge_package_budgets(prior.get(field), value, fill_only=True) if (
                        repost or amount_order_unknown) else full
                    if amount_order_unknown and semantic(field, full) != semantic(field, value):
                        record_amount_revision(merged, item, field)
                elif (field in AMOUNT_FIELDS and amount_order_unknown and value is not None
                      and prior.get(field) is not None and value != prior[field]):
                    record_amount_revision(merged, item, field)
                    continue
                same = semantic(field, value) == semantic(field, prior.get(field))
                lost_date = field == "deadline" and deadline_value(prior) and not deadline_value(item)
                pending_proof = merged["evidence"].get(field, {})
                pending = pending_proof.get("pending_revision")
                if pending and not amount_order_unknown and not repost and confirms_amount_scope(field, item, pending):
                    merged["evidence"][field] = {key: entry for key, entry in pending_proof.items()
                                                 if key != "pending_revision"}
                    pending = None
                if same and not pending and not lost_date and (not repost or field not in merged["evidence"]):
                    merge_evidence(merged, item, field)
                if repost and field != "package_budgets" and prior.get(field) not in (None, "", []):
                    continue
                if value not in (None, "", []) and not same and not (field == "status" and prior.get(field) == "终止" and not correction):
                    merged[field] = value
                    if not pending:
                        merge_evidence(merged, item, field)
            if (deadline_proof and not merged.get("deadline")
                  and (deadline_proof.get("status") == "仅日期" or not deadline_value(prior))
                  and (not repost or not deadline_value(prior))):
                merge_evidence(merged, item, "deadline")
            if correction and item.get("correction"):
                merged["correction"] = item["correction"]
        apply_deadline_review(prior, merged, item, trusted_revision, enrichment)
        review = merged["evidence"].get("deadline_hold")
        new_conflict = bool(review and review.get("conflict") and
                            review["conflict"] != prior.get("evidence", {}).get("deadline_hold", {}).get("conflict"))
        updated = new_conflict or any(semantic(field, prior.get(field)) != semantic(field, merged.get(field))
                      for field in (*FIELDS, "correction")) or deadline_value(prior) != deadline_value(merged)
        if updated and not stale and not repost:
            merged["url"] = item["url"]
            if not (amount_order_unknown and item["url"] == prior["url"]
                    and prior.get("published_precision") == "time" and item.get("published_precision") == "date"):
                merged["published"] = item.get("published") or prior.get("published")
                merged["published_precision"] = item.get("published_precision") or prior.get("published_precision")
        if not repost and item["url"] == merged["url"]:
            if order == 1 or (not stale and item.get("published_precision") == "time"):
                merged.update(published=item["published"],
                              published_precision=item.get("published_precision") or merged.get("published_precision"))
        subscribed = matches(merged, criteria) or (correction and bool(project["subscribed"]))
        stage_changed = stage_change and merged["kind"] != prior["kind"]
        if stage_changed and merged.get("number") and merged.get("buyer"):
            new_key = identity(merged)
            if not db.execute("SELECT 1 FROM projects WHERE identity=? AND id!=?", (new_key, project_id)).fetchone():
                db.execute("UPDATE projects SET identity=? WHERE id=?", (new_key, project_id))
        changes = business_changes(prior, merged) if not stale and not repost else {}
        if stage_changed:
            changes["公告阶段"] = [prior["kind"], merged["kind"]]
        event = "采购阶段更新" if stage_changed else "项目变更" if changes else None
        if enrichment and project["subscribed"]:
            event = None
        if review:
            merged["deadline"] = None
        db.execute("UPDATE projects SET data=?,subscribed=?,updated=? WHERE id=?",
                   (encode(merged), subscribed, time if updated else project["updated"], project_id))
        clock = now()
        if reminder_terms(previous_project, project["subscribed"], clock) != reminder_terms(merged, subscribed, clock):
            reconcile_reminder_deliveries(db, clock=clock, project_id=project_id, project_data=merged,
                                          subscribed=subscribed)
    if not old_notice and (project is None or item["kind"] not in ("更正", "终止")):
        intent = first_intent if silent else "live"
        if intent:
            item["pending_first_notice"] = intent
    send_event = event if subscribed and not silent else None
    send_first = (send_event != "采购阶段更新"
                  and first_notice_due(item, criteria, silent=silent, enrichment=enrichment))
    if send_first or send_event == "采购阶段更新":
        item.pop("pending_first_notice", None)
    db.execute("""INSERT INTO notices VALUES(?,?,?,?,?,?) ON CONFLICT(url) DO UPDATE SET
               fingerprint=excluded.fingerprint,data=excluded.data""",
               (item["url"], project_id, source, fingerprint, encode(item), time))
    if project is None or old_notice or not history:
        db.execute("INSERT INTO versions(project_id,url,data,time) VALUES(?,?,?,?)",
                   (project_id, item["url"], encode(item), time))
    if send_event:
        emit(db, project_id, send_event, {**merged, "changes": changes, "source_url": item["url"]}, destinations)
    if send_first:
        emit(db, project_id, "新标讯", {**item, "changes": {}, "source_url": item["url"]}, destinations)
    return project_id


def incomplete_identity(item):
    return not norm(item.get("buyer")) or not norm(item.get("number")) or "..." in item.get("number", "")


def reminder_terms(item, subscribed, clock):
    hold = item.get("evidence", {}).get("deadline_hold")
    deadline = hold.get("deadline") if hold else item.get("deadline")
    if not subscribed or not deadline or item.get("status") == "终止" or item.get("link_review"):
        return None, None, False
    remaining = datetime.fromisoformat(deadline) - clock
    if remaining <= timedelta(0):
        return None, None, False
    hours = 24 if remaining <= timedelta(hours=24) else 72 if remaining <= timedelta(days=3) else None
    return deadline, hours, bool(hold or item.get("status") == "暂停")


def reminder_delivery_state(item, subscribed, event, clock, *, was_held=False):
    deadline, hours, held = reminder_terms(item, subscribed, clock)
    if not deadline or event.get("deadline") != deadline:
        return "cancel"
    if held:
        return "hold"
    if was_held and event.get("hours") != hours:
        return "cancel"
    return "send" if hours else "hold"


def set_reminder_delivery_state(db, row, event, state, clock):
    key = (row["event_id"], row["channel"])
    error = row["error"] or ""
    if state == "cancel":
        db.execute("""UPDATE deliveries SET sent=?,error=? WHERE event_id=? AND channel=? AND sent IS NULL""",
                   (stamp(clock), "已取消，截止、资格或预警档位已变化", *key))
    elif state == "hold" and not error.startswith(REMINDER_HOLD_PREFIX):
        held_error = REMINDER_HOLD_PREFIX + encode([row["next_try"], row["error"]])
        db.execute("""UPDATE deliveries SET next_try=?,error=? WHERE event_id=? AND channel=? AND sent IS NULL""",
                   (max(row["next_try"], event["deadline"]), held_error, *key))
    elif state == "send" and error.startswith(REMINDER_HOLD_PREFIX):
        next_try, previous_error = json.loads(error[len(REMINDER_HOLD_PREFIX):])
        db.execute("""UPDATE deliveries SET next_try=?,error=? WHERE event_id=? AND channel=? AND sent IS NULL""",
                   (next_try, previous_error, *key))


def reconcile_reminder_deliveries(db, clock, *, project_id=None, project_data=None, subscribed=None):
    if project_id is None:
        rows = db.execute("""SELECT d.*,e.data AS event_data,p.data AS project_data,p.subscribed
            FROM deliveries d JOIN events e ON e.id=d.event_id JOIN projects p ON p.id=e.project_id
            WHERE d.sent IS NULL AND e.kind='截止预警'""").fetchall()
    else:
        rows = db.execute("""SELECT d.*,e.data AS event_data FROM deliveries d JOIN events e ON e.id=d.event_id
            WHERE d.sent IS NULL AND e.kind='截止预警' AND e.project_id=?""", (project_id,)).fetchall()
    for row in rows:
        event = json.loads(row["event_data"])
        item = project_data if project_id is not None else json.loads(row["project_data"])
        eligible = subscribed if project_id is not None else row["subscribed"]
        held = (row["error"] or "").startswith(REMINDER_HOLD_PREFIX)
        state = reminder_delivery_state(item, eligible, event, clock, was_held=held)
        set_reminder_delivery_state(db, row, event, state, clock)


def reminders(db, destinations, clock=None):
    clock = clock or now()
    reconcile_reminder_deliveries(db, clock)
    for row in db.execute("SELECT id,data FROM projects WHERE subscribed=1").fetchall():
        item = json.loads(row["data"])
        deadline, threshold, held = reminder_terms(item, True, clock)
        if held or not threshold:
            continue
        emit(db, row["id"], "截止预警", {**item, "hours": threshold}, destinations,
             f"{row['id']}:{deadline}:{threshold}")
