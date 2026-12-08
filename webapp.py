import asyncio
import io
import json
from contextlib import asynccontextmanager
from datetime import date, timedelta
from typing import Literal

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse
from openpyxl import Workbook
from playwright.async_api import Error as PlaywrightError
from pydantic import BaseModel, Field, model_validator
from starlette.middleware.trustedhost import TrustedHostMiddleware

import dated_scan
import integrity
import runtime_observation as observation
from instance_lock import collection_instance
from fujian_session import FujianSession, SOURCE, VerificationChanged
from migrate_channel_ids import initialize_runtime
from source_validator import CollectionPaused, ConfigurationError, effective_enabled
import daily_digest
from monitor import HISTORY_LIMIT, fujian_channels, feishu_setup_status, loop, schedule, schedule_backfill, schedule_details, send_daily_digest, send_due, send_verification_notifications, settings, source_list, states, targets
from storage import KINDS, REGIONS, ROOT, connection, encode, matches, now, rule, stamp


@asynccontextmanager
async def collection_lifespan(app):
    initialize_runtime()
    fujian = FujianSession({}, channel_provider=fujian_channels)
    app.state.fujian = fujian
    with connection() as db:
        db.executemany("""UPDATE source_verifications SET opened_at=NULL
            WHERE source=? AND channel=? AND recovered_at IS NULL""", ((SOURCE, key) for key in fujian.channels))
        digest_enabled = daily_digest.recover(db)
    app.state.collection_tick = None

    def collection_tick():
        app.state.collection_tick = now()

    tasks = [asyncio.create_task(loop(action, interval)) for action, interval in (
        (lambda: schedule(fujian, on_tick=collection_tick), 15), (schedule_details, 15), (lambda: schedule_backfill(fujian), 15),
        (lambda: send_due(settings()), 20))]
    if digest_enabled:
        tasks.append(asyncio.create_task(loop(lambda: send_daily_digest(settings()), 20)))
    if fujian:
        tasks.append(asyncio.create_task(loop(fujian.observe, 2)))
        tasks.append(asyncio.create_task(send_verification_notifications(fujian)))
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if fujian:
            await fujian.close()


@asynccontextmanager
async def lifespan(app):
    with collection_instance():
        async with collection_lifespan(app):
            yield


app = FastAPI(title="消防应急标讯", lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "[::1]"])


class Rule(BaseModel):
    include: list[str] = Field(max_length=100)
    exclude: list[str] = Field(max_length=100)
    mode: Literal["any", "all"]
    regions: list[str]
    kinds: list[str]
    content: str = Field(max_length=200)
    buyer: str = Field(max_length=200)
    minimum: float | None = Field(ge=0, allow_inf_nan=False)
    maximum: float | None = Field(ge=0, allow_inf_nan=False)
    unknown_budget: bool
    unknown_buyer: bool = False
    nationwide: bool

    @model_validator(mode="after")
    def limits(self):
        if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum:
            raise ValueError("最低预算不得高于最高预算")
        return self


def show(row):
    return {**json.loads(row["data"]), "id": row["id"], "subscribed": bool(row["subscribed"]),
            "first_seen": row["first_seen"], "updated": row["updated"]}


def select(q, region, kind, subscribed, offset, limit):
    conditions = []
    args = []
    if q:
        conditions.append("(instr(lower(data),lower(?))>0)")
        args.append(q)
    for label, value in (("region", region), ("kind", kind)):
        if value:
            conditions.append(f"json_extract(data,'$.{label}')=?")
            args.append(value)
    if subscribed:
        conditions.append("subscribed=1")
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    with connection() as db:
        db.execute("BEGIN")
        total = db.execute("SELECT count(*) FROM projects" + where, args).fetchone()[0]
        rows = db.execute("SELECT * FROM projects" + where +
                          " ORDER BY coalesce(json_extract(data,'$.published'),updated) DESC,id DESC LIMIT ? OFFSET ?",
                          (*args, limit, offset)).fetchall()
    return dict(total=total, items=[show(row) for row in rows])


@app.get("/")
def index():
    return FileResponse(ROOT / "index.html")


@app.get("/api/v1/notices")
def notices(q: str = "", region: str = "", kind: str = "", subscribed: bool = True,
            offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=200)):
    return select(q, region, kind, subscribed, offset, limit)


@app.get("/api/v1/notices/{project_id}")
def project(project_id: int):
    with connection() as db:
        row = db.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        if not row:
            redirect = db.execute("""SELECT correct_project_id FROM fujian_link_reviews
                WHERE old_project_id=? AND correct_project_id IS NOT NULL""", (project_id,)).fetchone()
            if redirect:
                project_id = redirect[0]
                row = db.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        if not row:
            raise HTTPException(404)
        origins = [dict(entry) for entry in db.execute("SELECT url,source,first_seen FROM notices WHERE project_id=?", (project_id,))]
        blocked = {entry[0] for entry in db.execute("SELECT url FROM fujian_link_reviews WHERE old_project_id=? AND correct_url IS NULL", (project_id,))}
        origins = [origin for origin in origins if origin["url"] not in blocked]
        history = [{**json.loads(entry["data"]), "observed": entry["time"]}
                   for entry in db.execute("SELECT data,time FROM versions WHERE project_id=? ORDER BY id DESC", (project_id,))]
        aliases = dict(db.execute("SELECT url,correct_url FROM fujian_link_reviews WHERE correct_project_id=?", (project_id,)))
        for version in history:
            version["url"] = aliases.get(version.get("url"), version.get("url"))
            if version["url"] in blocked:
                version["url"] = None
    return dict(project=show(row), sources=origins, versions=history)


@app.get("/api/v1/events")
def events(after: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=500)):
    with connection() as db:
        rows = db.execute("SELECT * FROM events WHERE id>? ORDER BY id LIMIT ?", (after, limit)).fetchall()
    return dict(next_cursor=rows[-1]["id"] if rows else after,
                items=[dict(id=row["id"], project_id=row["project_id"], kind=row["kind"],
                            time=row["time"], notice=json.loads(row["data"])) for row in rows])


@app.get("/api/v1/deliveries")
def deliveries():
    with connection() as db:
        rows = db.execute("""SELECT e.id,e.kind,e.time,json_extract(e.data,'$.title') title,d.channel,d.sent,d.attempts,d.error
                          FROM events e LEFT JOIN deliveries d ON d.event_id=e.id
                          ORDER BY e.id DESC,d.channel LIMIT 100""").fetchall()
    config = settings()
    return dict(destinations=list(targets(config)), feishu_status=feishu_setup_status(config),
                items=[dict(row) for row in rows])


@app.get("/api/v1/sources")
def sources():
    try:
        return states()
    except ConfigurationError as exc:
        raise HTTPException(503, str(exc)) from exc


@app.get("/api/v1/sources/{channel_id}/coverage")
def source_coverage(channel_id: str, date: date, before_attempt: int | None = Query(None, gt=0),
                    before_round: int | None = Query(None, gt=0), after_article: str | None = Query(None)):
    try:
        selected = next(((source, channel) for key, source, channel in source_list() if key == channel_id), None)
    except ConfigurationError as exc:
        raise HTTPException(503, str(exc)) from exc
    if selected is None:
        raise HTTPException(404, "未找到栏目")
    source, channel = selected
    calculated_at = now()
    if date > calculated_at.date():
        raise HTTPException(422, "请选择北京时间今天或更早的日期")
    with connection(read_only=True) as db:
        db.execute("BEGIN")
        row = db.execute("SELECT data FROM channels WHERE id=?", (channel_id,)).fetchone()
        saved = json.loads(row["data"]) if row else {}
        detail = dated_scan.coverage_detail(db, channel_id, channel, date, calculated_at, source=source["id"],
                                            before_attempt=before_attempt, before_round=before_round,
                                            after_article=after_article)
    return dict(id=channel_id, enabled=effective_enabled(source, channel), status=saved.get("status"),
                error=saved.get("error"), last_list=saved.get("last_list"),
                last_backfill_list=saved.get("last_backfill_list"), **detail)


def integrity_clock(day):
    calculated_at = now()
    calculated_at = calculated_at.replace(microsecond=calculated_at.microsecond // 1000 * 1000)
    day = day or calculated_at.date()
    if day > calculated_at.date():
        raise HTTPException(422, "请选择北京时间今天或更早的日期")
    return day, calculated_at


def integrity_sources():
    try:
        return list(source_list())
    except ConfigurationError as exc:
        raise HTTPException(503, str(exc)) from exc


def scheduler_health(request, calculated_at):
    tick = getattr(request.app.state, "collection_tick", None)
    if tick is None:
        return "unknown"
    return "active" if calculated_at - tick < timedelta(seconds=60) else "stalled"


@app.get("/api/v1/operations")
def operations():
    entries = integrity_sources()
    managed = {key for key, source, channel in entries if source["id"] == SOURCE
               and source.get("manual_verification") and effective_enabled(source, channel)}
    with connection(read_only=True) as db:
        db.execute("BEGIN")
        current = integrity.fujian_session.active_verification(db, managed) if managed else None
        return observation.readonly_snapshot(db, (
            (key, source, effective_enabled(source, channel)) for key, source, channel in entries),
            now(), bool(current), HISTORY_LIMIT)


@app.get("/api/v1/integrity")
def integrity_summary(request: Request, date: date | None = None):
    day, calculated_at = integrity_clock(date)
    entries = integrity_sources()
    with connection(read_only=True) as db:
        db.execute("BEGIN")
        return integrity.summary(db, entries, day, calculated_at, scheduler_health(request, calculated_at))


@app.get("/api/v1/integrity/{channel_id}")
def integrity_detail(channel_id: str, request: Request, date: date, before_attempt: int | None = Query(None, gt=0),
                     before_round: int | None = Query(None, gt=0), after_article: str | None = Query(None),
                     job_offset: int = Query(0, ge=0)):
    day, calculated_at = integrity_clock(date)
    entries = integrity_sources()
    selected = next((entry for entry in entries if entry[0] == channel_id), None)
    if selected is None:
        raise HTTPException(404, "未找到栏目")
    _, source, channel = selected
    with connection(read_only=True) as db:
        db.execute("BEGIN")
        saved, current, queues, outcomes = integrity.snapshot(db, entries)
        view, jobs = integrity.channel_view(db, selected, saved.get(channel_id, {}), day, calculated_at,
                                           scheduler_health(request, calculated_at), current, queues, outcomes,
                                           shadow_history_limit=HISTORY_LIMIT)
        detail = dated_scan.coverage_detail(db, channel_id, channel, day, calculated_at, source=source["id"],
                                           before_attempt=before_attempt, before_round=before_round,
                                           after_article=after_article)
        detail.pop("pending_jobs")
        reconciliation = detail["reconciliation"]
        view["shadow"]["stages"] = (None if reconciliation is None else dict(
            candidates=reconciliation["expected"], body=reconciliation["body"],
            fields=reconciliation["fields"], attachments=reconciliation["attachments"]))
        limit = integrity.JOB_PAGE_SIZE
        return dict(detail, **view, jobs=jobs[job_offset:job_offset + limit],
                    next_job=job_offset + limit if job_offset + limit < len(jobs) else None)


@app.post("/api/v1/source-verifications/{verification_id}/open")
async def open_source_verification(verification_id: int, request: Request):
    origin = request.headers.get("origin")
    if request.headers.get("sec-fetch-site") == "cross-site" or (
            origin and origin != f"{request.url.scheme}://{request.url.netloc}"):
        raise HTTPException(403, "请从本机采集状态页打开验证窗口")
    if not request.app.state.fujian:
        raise HTTPException(409, "福建省站人工接管未启用")
    try:
        await request.app.state.fujian.open_verification(verification_id)
    except (VerificationChanged, CollectionPaused) as exc:
        raise HTTPException(409, str(exc)) from exc
    except (OSError, TimeoutError, ValueError, PlaywrightError) as exc:
        raise HTTPException(503, "福建省站窗口未能加载，请检查连接后重试") from exc
    return {"opened": True}


@app.get("/api/v1/rule")
def get_rule():
    with connection() as db:
        return dict(rule=rule(db), kinds=KINDS, regions=REGIONS)


@app.put("/api/v1/rule")
def save_rule(body: Rule):
    criteria = body.model_dump()
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("UPDATE rules SET data=? WHERE id=1", (encode(criteria),))
        rows = db.execute("SELECT id,data FROM projects").fetchall()
        db.executemany("UPDATE projects SET subscribed=? WHERE id=?",
                       [(matches(json.loads(row["data"]), criteria), row["id"]) for row in rows])
    return {"saved": True}


@app.post("/api/v1/rule/preview")
def preview(body: Rule):
    criteria = body.model_dump()
    rows = select("", "", "", False, 0, -1)["items"]
    saved = {row["id"] for row in rows if row["subscribed"]}
    result = [row for row in rows if matches(row, criteria)]
    draft = {row["id"] for row in result}
    return dict(total=len(result), items=result[:10], saved_total=len(saved),
                added_total=len(draft - saved), removed_total=len(saved - draft))


@app.get("/api/v1/export.xlsx")
def export(q: str = "", region: str = "", kind: str = "", subscribed: bool = True):
    book = Workbook(write_only=True)
    sheet = book.create_sheet("标讯")
    columns = [("title", "标题"), ("url", "来源链接"), ("published", "发布时间"), ("region", "地区"),
               ("kind", "类型"), ("budget", "预算（元）"), ("buyer", "采购人"), ("deadline", "递交截止"),
               ("content", "采购内容"), ("number", "项目编号"), ("package", "包号"), ("status", "状态"),
               ("ceiling", "最高限价（元）"), ("budget_raw", "预算原文"), ("budget_source", "预算出处"),
               ("deadline_raw", "截止原文"), ("deadline_source", "截止出处"),
               ("registration_deadline", "报名截止"), ("document_deadline", "文件获取截止"), ("opening_at", "开标时间")]
    sheet.append([label for _, label in columns])
    for row in select(q, region, kind, subscribed, 0, -1)["items"]:
        if row.get("link_review"):
            row["url"] = None
        budget = row.get("evidence", {}).get("budget", {})
        deadline = row.get("evidence", {}).get("deadline", {})
        row.update(budget_raw=budget.get("raw"), budget_source=budget.get("url"),
                   deadline_raw=deadline.get("raw"), deadline_source=deadline.get("url"))
        if row.get("published_precision") == "date" and row.get("published"):
            row["published"] = row["published"][:10]
        values = [row.get(field) for field, _ in columns]
        sheet.append(["'" + value if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@"))
                      else value for value in values])
    buffer = io.BytesIO()
    book.save(buffer)
    buffer.seek(0)
    return StreamingResponse(buffer, media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                             headers={"Content-Disposition": f'attachment; filename="notices-{stamp()[:10]}.xlsx"'})
