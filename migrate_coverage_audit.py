"""Install the TenderMonitor coverage audit schema while collection is stopped."""

import argparse
import sqlite3
from contextlib import closing
from pathlib import Path

import coverage_audit as audit
from migrate_channel_ids import backup_database, check_database, preflight, snapshot


def migrate(path, backup):
    if not path.is_file() or path.resolve() == backup.resolve():
        raise ValueError("需要现有 SQLite 数据库及独立备份路径")
    with closing(sqlite3.connect(path, timeout=5)) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        preflight(db)
        check_database(db)
        if audit.has_version(db):
            return None
        before, _ = snapshot(db, {})
        if not {"dated_list_scans", "dated_list_coverage", "detail_jobs", "notices"} <= before.keys():
            raise ValueError("输入库缺少现有采集表")
        backup_database(path, backup)
        with closing(sqlite3.connect(backup)) as copied:
            if snapshot(copied, {})[0] != before:
                raise ValueError("备份内容与迁移快照不一致")
        audit.create_schema(db)
        after, _ = snapshot(db, {})
        if any(after.get(table) != contents for table, contents in before.items()):
            raise ValueError("迁移前后数据校对失败")
        check_database(db)
        audit.record_version(db)
        return {table: values[0] for table, values in before.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--backup", type=Path, required=True)
    args = parser.parse_args()
    try:
        counts = migrate(args.database, args.backup)
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.exit(1, f"覆盖审计迁移失败: {exc}\n")
    print(f"{audit.VERSION}: " + ("已安装，本次仅核验" if counts is None else "迁移完成，备份 " + str(args.backup)))
    for table, count in (counts or {}).items():
        print(f"{table}: {count} 行")


if __name__ == "__main__":
    main()
