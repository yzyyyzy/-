"""Probe one listing page and up to two real details per enabled channel."""
import asyncio
import json
import os
from datetime import timedelta

from collector import Fetcher, detail, scan_list
from monitor import source_list
from storage import ROOT, now, stamp
from source_validator import CollectionPaused, collection_guard, effective_enabled


async def verify(key, source, channel, gate):
    report = dict(id=key, source=source["name"], channel=channel["name"], url=channel["url"], examples=[])
    async with gate, Fetcher(guard=collection_guard(key)) as fetcher:
        try:
            cursor = {}
            rows, incomplete = await scan_list(fetcher, channel, now() - timedelta(days=7), page_limit=1, cursor=cursor)
            report["listed"] = len(rows)
            for row in rows[:2]:
                try:
                    item = await detail(fetcher, row, source, channel)
                    report["examples"].append({name: item.get(name) for name in (
                        "title", "url", "kind", "published", "number", "buyer", "budget", "deadline")})
                except CollectionPaused:
                    raise
                except Exception as exc:
                    report["examples"].append(dict(url=row["url"], error=str(exc)[:300]))
            report["status"] = ("已验证样本" if any("title" in item for item in report["examples"])
                                else "不可用或未验证详情")
            if channel.get("national") and not rows and cursor.get("recognized") and not incomplete:
                report["status"] = "暂无目标地区公告"
        except CollectionPaused:
            report.update(status="已暂停")
        except Exception as exc:
            report.update(status="不可用", error=str(exc)[:300])
    print(key, report["status"], report.get("listed", 0), flush=True)
    return report


async def main():
    os.environ.setdefault("PLAYWRIGHT_BROWSERS_PATH", str(ROOT / ".browser"))
    gate = asyncio.Semaphore(5)
    reports = await asyncio.gather(*(verify(key, source, channel, gate)
        for key, source, channel in source_list() if effective_enabled(source, channel)))
    path = ROOT / "data" / "source-verification.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(dict(time=stamp(), channels=reports), ensure_ascii=False, indent=2), encoding="utf-8")
    print(path)


if __name__ == "__main__":
    asyncio.run(main())
