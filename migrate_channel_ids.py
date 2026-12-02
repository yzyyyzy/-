"""Migrate the frozen TenderMonitor legacy channel IDs while the service is stopped."""

import argparse
import hashlib
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import storage
from source_validator import ID, iter_channels, read_sources
from storage import DB, ROOT, now, stamp

VERSION = "stable-channel-ids-v1"
COLUMNS = {
    "channels": "id",
    "backfill_jobs": "channel",
    "detail_jobs": "channel",
    "dated_list_scans": "channel",
    "dated_list_pages": "channel",
    "dated_list_coverage": "channel",
    "source_verifications": "channel",
}


def check_database(db):
    if list(db.execute("PRAGMA integrity_check")) != [("ok",)]:
        raise ValueError("SQLite 完整性检查失败")
    if list(db.execute("PRAGMA foreign_key_check")):
        raise ValueError("SQLite 外键检查失败")


def table_names(db):
    return [name for (name,) in db.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]


def preflight(db):
    tables = table_names(db)
    for table, field in COLUMNS.items():
        if table not in tables:
            continue
        for (key,) in db.execute(f'SELECT DISTINCT "{field}" FROM "{table}"'):
            if not ID.fullmatch(key):
                raise ValueError(f"{table}.{field} 含旧栏目 ID {key!r}，请先离线执行 migrate_channel_ids.py")
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_verifications_active'").fetchone():
        raise ValueError("数据库仍使用旧验证索引，请先离线执行 migrate_channel_ids.py")


def initialize_runtime():
    import coverage_audit as audit

    sources = read_sources()
    if storage.DB.is_file():
        with closing(sqlite3.connect(storage.DB.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            preflight(db)
            if not audit.has_version(db):
                raise ValueError("请先离线执行 migrate_coverage_audit.py")
    storage.initialize()
    with storage.connection() as db:
        if not audit.has_version(db):
            audit.record_version(db)
    return sources


def snapshot(db, mapping):
    """Compare every persisted value, transforming only known channel columns."""
    out, per_channel = {}, {}
    for table in table_names(db):
        escaped = table.replace('"', '""')
        rows = db.execute(f'SELECT * FROM "{escaped}"')
        columns = [col[0] for col in rows.description]
        index = columns.index(COLUMNS[table]) if table in COLUMNS else None
        hashes, counts = [], {}
        for row in rows:
            if index is not None:
                key = mapping.get(row[index], row[index])
                row = (*row[:index], key, *row[index + 1:])
                counts[key] = counts.get(key, 0) + 1
            hashes.append(hashlib.sha256(repr(row).encode("utf-8")).digest())
        out[table] = len(hashes), hashlib.sha256(b"".join(sorted(hashes))).hexdigest()
        if index is not None:
            per_channel[table] = counts
    return out, per_channel


def backup_database(path, target):
    if target.exists():
        raise FileExistsError(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as source:
        with closing(sqlite3.connect(target)) as destination:
            source.backup(destination)
            check_database(destination)


def migrate(path, mapping, configured, backup):
    path = path.resolve()
    if not path.is_file() or path == backup.resolve():
        raise ValueError("需要独立备份路径及现有 SQLite 数据库")
    if len(set(mapping.values())) != len(mapping) or any(
            not ID.fullmatch(value) for value in mapping.values()):
        raise ValueError("栏目映射目标非法或重复")
    with closing(sqlite3.connect(path, timeout=5)) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        tables = table_names(db)
        if "schema_migrations" in tables and db.execute(
                "SELECT 1 FROM schema_migrations WHERE version=?", (VERSION,)).fetchone():
            preflight(db)
            check_database(db)
            return None
        if not {"channels", "backfill_jobs", "detail_jobs"} <= set(tables):
            raise ValueError("输入库缺少 TenderMonitor 核心表")
        errors, old_keys, new_keys = [], set(), set()
        for table, field in COLUMNS.items():
            if table not in tables:
                continue
            for (key,) in db.execute(f'SELECT DISTINCT "{field}" FROM "{table}"'):
                if key in mapping and mapping[key] in configured:
                    old_keys.add(key)
                elif key in configured:
                    new_keys.add(key)
                else:
                    errors.append(f"{table}.{field}: 未知栏目 {key!r}")
        for key in sorted(old_keys):
            if mapping[key] in new_keys:
                errors.append(f"数据库中旧 ID {key} 与目标 ID {mapping[key]} 同时存在")
        if errors:
            raise ValueError("\n".join(errors))
        before = snapshot(db, mapping)
        check_database(db)
        backup_database(path, backup)
        with closing(sqlite3.connect(backup)) as copy:
            if snapshot(copy, mapping) != before:
                raise ValueError("备份内容与迁移快照不一致")
        db.execute("PRAGMA defer_foreign_keys=ON")
        for table, field in COLUMNS.items():
            if table in tables:
                db.executemany(f'UPDATE "{table}" SET "{field}"=? WHERE "{field}"=?',
                               ((new, old) for old, new in mapping.items()))
        if "source_verifications" in tables:
            db.execute("DROP INDEX IF EXISTS source_verifications_active")
            db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS source_verifications_active_channel
                ON source_verifications(source,channel) WHERE recovered_at IS NULL""")
        if snapshot(db, {}) != before:
            raise ValueError("迁移前后数据校对失败，已回滚")
        preflight(db)
        check_database(db)
        db.execute("CREATE TABLE IF NOT EXISTS schema_migrations(version TEXT PRIMARY KEY, applied_at TEXT NOT NULL)")
        db.execute("INSERT INTO schema_migrations VALUES(?,?)", (VERSION, stamp()))
        return before[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, default=DB)
    parser.add_argument("--backup", type=Path, help="本次迁移前备份的完整路径")
    args = parser.parse_args()
    configured = {key for key, _, _ in iter_channels(read_sources())}
    mapping = json.loads((ROOT / "legacy_channel_ids.json").read_text(encoding="utf-8"))
    backup = args.backup or ROOT / "data" / "backups" / (
        "stable-channel-ids-" + now().strftime("%Y%m%d-%H%M%S-%f")) / "notices.sqlite3"
    try:
        counts = migrate(args.database, mapping, configured, backup)
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.exit(1, f"栏目迁移失败: {exc}\n")
    if counts is None:
        print("栏目 ID 迁移已完成，本次仅核验。")
    else:
        print(f"迁移完成。备份 {backup.resolve()}")
        for table, channel_counts in counts.items():
            print(f"{table}: {sum(channel_counts.values())} 行，{len(channel_counts)} 栏")


if __name__ == "__main__":
    main()
