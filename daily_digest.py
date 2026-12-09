"""Daily Feishu report selection, persistent delivery, and offline migration."""

import argparse
import json
import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path

import httpx

import storage
from feishu_messages import fits_post, link_node, original_url, post_content, short_text, text_node
from instance_lock import collection_instance

LOG = logging.getLogger("monitor")
TABLE = "daily_digest_deliveries"


class FeishuRejected(ValueError):
    """Feishu explicitly rejected this request."""


def has_table(db):
    return bool(db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (TABLE,)).fetchone())


def recover(db):
    # The caller holds the process-wide collection lock at startup.
    if not has_table(db):
        return False
    db.execute("""UPDATE daily_digest_deliveries SET state='unknown',error='服务中断，飞书受理状态待核'
                  WHERE state='sending'""")
    return True


def projects(db, report_date):
    criteria = storage.rule(db)
    # An explicit offset can move a publication into the previous or next local day.
    bounds = ((report_date - timedelta(days=1)).isoformat(),
              (report_date + timedelta(days=2)).isoformat())
    candidates = db.execute("""SELECT n.project_id,n.url,n.data FROM notices n
        WHERE substr(json_extract(n.data,'$.published'),1,10)>=?
          AND substr(json_extract(n.data,'$.published'),1,10)<?
          AND NOT EXISTS (SELECT 1 FROM fujian_link_reviews r WHERE r.url=n.url)
        ORDER BY n.project_id,n.url""", bounds)
    chosen = {}
    for project_id, url, raw in candidates:
        item = json.loads(raw)
        try:
            published = datetime.fromisoformat(item.get("published") or "")
        except (TypeError, ValueError):
            continue
        published = (published if published.tzinfo else published.replace(tzinfo=storage.TZ)).astimezone(storage.TZ)
        if published.date() != report_date or not storage.matches(item, criteria):
            continue
        rank = (published, url)
        if project_id not in chosen or rank > chosen[project_id][0]:
            chosen[project_id] = rank, dict(item, source_url=url)
    return [item for _, item in sorted(chosen.values(), key=lambda entry: entry[0])]


def compose(report_date, items):
    title = f"项目日报 · {report_date}"
    count = len(items)

    def page(number, total, entries):
        first = f"共 {count} 个项目"
        if total > 1:
            first += f"（第 {number}/{total} 页）"
        return post_content(title, [[text_node(first)], *(line for entry in entries for line in entry)])

    if not items:
        return [page(1, 1, [[[text_node("昨日无符合订阅条件的项目。")]]])]

    pages = []
    current = []
    # Reserve enough space for the final page numbers, even before the page count is known.
    for number, item in enumerate(items, 1):
        title_line = short_text(item.get("title"), 100) or "标题待核"
        region = short_text(item.get("region"), 24) or "地区待核"
        kind = short_text(item.get("kind"), 24) or "类型待核"
        heading = [text_node(f"{number}. "), text_node(title_line)]
        entry = [heading, [text_node(f"{region} · {kind}")]]
        if url := original_url(item):
            heading[1] = dict(link_node(url), text=title_line)
            if not fits_post(page(count, count, [entry])):
                heading[1] = text_node(title_line)
        if not fits_post(page(count, count, [*current, entry])):
            pages.append(current)
            current = []
        current.append(entry)
    pages.append(current)
    return [page(i, len(pages), entries) for i, entries in enumerate(pages, 1)]


def prepare(report_date):
    with storage.connection(read_only=True) as db:
        db.execute("BEGIN")
        if not has_table(db):
            return False
        if db.execute("SELECT 1 FROM daily_digest_deliveries WHERE report_date=?", (report_date.isoformat(),)).fetchone():
            return True
        entries = projects(db, report_date)
    messages = compose(report_date, entries)
    date_key = report_date.isoformat()
    with storage.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        if not db.execute("SELECT 1 FROM daily_digest_deliveries WHERE report_date=?", (date_key,)).fetchone():
            db.executemany("""INSERT INTO daily_digest_deliveries(report_date,part,payload)
                              VALUES (?,?,?)""",
                           [(date_key, part, storage.encode(message)) for part, message in enumerate(messages, 1)])
    return True


def claim(report_date, now):
    with storage.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT d.part,d.payload,d.attempts FROM daily_digest_deliveries d
                            WHERE d.report_date=? AND d.state IN ('pending','retry') AND d.next_try<=?
                              AND NOT EXISTS (SELECT 1 FROM daily_digest_deliveries p
                                              WHERE p.report_date=d.report_date AND p.part<d.part
                                                AND p.state IN ('pending','sending','retry'))
                            ORDER BY d.part LIMIT 1""",
                        (report_date, storage.stamp(now))).fetchone()
        if row:
            db.execute("""UPDATE daily_digest_deliveries SET state='sending',attempts=attempts+1
                          WHERE report_date=? AND part=?""", (report_date, row["part"]))
        return row


def outcome(exc):
    if isinstance(exc, (FeishuRejected, httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
        return "retry", str(exc)[:120] if isinstance(exc, FeishuRejected) else type(exc).__name__
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return ("retry" if 400 <= status < 500 and status != 408 else "unknown"), f"HTTP {status}"
    return "unknown", type(exc).__name__


async def deliver(send, *, clock):
    now = clock().astimezone(storage.TZ)
    if now.hour < 7:
        return
    report_date = now.date() - timedelta(days=1)
    if not prepare(report_date):
        return
    date_key = report_date.isoformat()
    for _ in range(5):
        attempt_at = clock().astimezone(storage.TZ)
        if attempt_at.date() != now.date():
            break
        row = claim(date_key, attempt_at)
        if row is None:
            break
        try:
            await send(json.loads(row["payload"]))
        except Exception as exc:
            state, error = outcome(exc)
            LOG.warning("日报投递 %s 第 %s 页 %s：%s", report_date, row["part"], state, error)
        else:
            state, error = "sent", None
        finished = clock().astimezone(storage.TZ)
        delay = min(30 * 2 ** min(row["attempts"], 7), 3600)
        with storage.connection() as db:
            db.execute("""UPDATE daily_digest_deliveries SET state=?,next_try=?,sent_at=?,error=?
                          WHERE report_date=? AND part=? AND state='sending'""",
                       (state, storage.stamp(finished + timedelta(seconds=delay)) if state == "retry" else "",
                        storage.stamp(finished) if state == "sent" else None, error, date_key, row["part"]))


def verify_database(db):
    if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok" or db.execute("PRAGMA foreign_key_check").fetchone():
        raise ValueError("SQLite 完整性或外键检查失败")


def migrate(database, backup):
    database, backup = database.resolve(), backup.resolve()
    if not database.is_file() or backup == database or backup.exists():
        raise ValueError("需要现有数据库及一个不存在的独立备份路径")
    with collection_instance(database), storage.connection(database) as db:
        if has_table(db):
            verify_database(db)
            return False
        verify_database(db)
        # Reserve the destination so SQLite cannot overwrite a concurrently created file.
        with backup.open("xb"):
            pass
        with closing(sqlite3.connect(backup)) as copy:
            db.backup(copy)
            verify_database(copy)
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE daily_digest_deliveries(
            report_date TEXT NOT NULL,
            part INTEGER NOT NULL CHECK(part>0),
            payload TEXT NOT NULL,
            state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','sending','sent','retry','unknown')),
            attempts INTEGER NOT NULL DEFAULT 0,
            next_try TEXT NOT NULL DEFAULT '',
            sent_at TEXT,
            error TEXT,
            PRIMARY KEY(report_date,part))""")
        verify_database(db)
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="离线添加日报投递表")
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--backup", type=Path, required=True)
    args = parser.parse_args()
    print("已添加日报投递表" if migrate(args.database, args.backup) else "日报投递表已存在")