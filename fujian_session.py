import asyncio
import logging
import re
from datetime import timedelta
from urllib.parse import urlsplit

from storage import ROOT, connection, stamp, now

SOURCE = "fj-cg"
LOG = logging.getLogger("monitor")
HOST = "zfcg.czt.fujian.gov.cn"
CAPTCHA_INPUT = '#verifycode, input[placeholder="请输入验证码"]'
PAGE_STATE = r"""([selector, captchaInput]) => {
  const visible = el => el && el.getClientRects().length && getComputedStyle(el).visibility === 'visible';
  const inputs = [...document.querySelectorAll(captchaInput)].filter(visible);
  const empty = [...document.querySelectorAll('.el-table__empty-text')].find(visible)?.innerText.trim() || '';
  const warnings = [...document.querySelectorAll('.dealCodeInfo,.el-table__empty-text,.el-message,.el-alert,.el-form-item__error')]
    .filter(visible).map(el => el.innerText.trim()).join(' ');
  const blocked = /请完成.{0,8}验证码|请输入验证码|验证码.{0,8}(错误|有误|无效|过期|必填|不能为空)/.test(warnings);
  const nodes = [...document.querySelectorAll(selector)];
  const tableRows = nodes.some(node => node.tagName === 'TR');
  let invalidRows = 0;
  const rows = nodes.flatMap((node, index) => {
    if (!visible(node)) return [];
    if (!tableRows) return [[node.getAttribute('href'), node.innerText.trim()]];
    const table = node.closest('.el-table');
    const heads = Array.from(table?.querySelectorAll('.el-table__header-wrapper thead tr:last-child th') || []);
    const labels = heads.map(cell => cell.innerText.trim());
    const cell = (...names) => (node.cells[labels.findIndex(label => names.includes(label))]?.innerText || '').trim();
    const title = cell('公告标题', '标题');
    const date = cell('发布时间', '发布日期');
    if (!title || !/^20\d{2}-\d{2}-\d{2}(?:\s|$)/.test(date)) {
      invalidRows++;
      return [];
    }
    return [[index, title, date, cell('采购单位', '采购人'), cell('区划')]];
  });
  return {
    captcha: inputs.some(el => !el.closest('form.formState')) || (inputs.length > 0 && blocked),
    menu: [...document.querySelectorAll('.el-menu-item.is-active')].find(visible)?.innerText.trim() || '',
    loading: [...document.querySelectorAll('.el-table .el-loading-mask')].some(visible),
    rows, invalidRows,
    empty: /^(暂无数据|暂无记录|无数据|无记录|未查询到(?:相关)?数据|没有查询到(?:相关)?数据)[。！!]?$/.test(empty),
    page: Number([...document.querySelectorAll('.el-pager li.active, .el-pager [aria-current=page]')]
      .find(visible)?.textContent) || 1
  };
}"""


class FujianCaptchaRequired(ValueError):
    def __init__(self):
        super().__init__("福建省政府采购网需要人工验证码")


class VerificationChanged(ValueError):
    pass


def active_verification(db):
    return db.execute("""SELECT * FROM source_verifications
        WHERE source=? AND recovered_at IS NULL""", (SOURCE,)).fetchone()


def record_challenge(db, key):
    at = stamp()
    pending = pending_latest(db)
    if pending and pending["channel"] == key:
        db.execute("""UPDATE source_verifications SET recovered_at=NULL,opened_at=NULL,
            reminder_cancelled_at=NULL WHERE id=? AND NOT EXISTS
            (SELECT 1 FROM source_verifications WHERE source=? AND recovered_at IS NULL)""",
                   (pending["id"], SOURCE))
    db.execute("""INSERT OR IGNORE INTO source_verifications
        (source,channel,detected_at,reminder_next_try) VALUES(?,?,?,?)""", (SOURCE, key, at, at))
    return active_verification(db)["id"]


def pending_latest(db):
    return db.execute("""SELECT id,channel FROM source_verifications
        WHERE id=(SELECT max(id) FROM source_verifications WHERE source=?)
        AND recovered_at IS NOT NULL AND latest_checked_at IS NULL""", (SOURCE,)).fetchone()


def latest_checked(db, key):
    db.execute("""UPDATE source_verifications SET latest_checked_at=?
        WHERE source=? AND channel=? AND recovered_at IS NOT NULL AND latest_checked_at IS NULL""",
               (stamp(), SOURCE, key))


def verification_status(db, channels, configured):
    item = db.execute("SELECT * FROM source_verifications WHERE source=? ORDER BY id DESC LIMIT 1", (SOURCE,)).fetchone()
    if item is None:
        return None
    affected = [key for key, source, _ in channels if source["id"] == SOURCE and source.get("enabled", True)]
    labels = {key: channel["name"] for key, _, channel in channels if key in affected}
    is_active = not item["recovered_at"]
    oldest = db.execute("SELECT min(lower_bound) FROM backfill_jobs WHERE channel LIKE 'fj-cg:%'").fetchone()[0]
    reminder = ("已送达" if item["reminder_sent_at"] else "已取消" if item["reminder_cancelled_at"]
                else "未配置飞书" if not configured else "失败待重试" if item["reminder_error"] else "待发送")
    return dict(id=item["id"], active=is_active, state=("已恢复采集" if not is_active else
                "正在验证" if item["opened_at"] else "待人工验证"), trigger_channel=item["channel"],
                trigger_name=labels.get(item["channel"]),
                menu_name=next((channel["actions"][0]["text"] for key, _, channel in channels
                                if key == item["channel"]), None),
                affected_channels=list(labels.values()) if is_active else [], detected_at=item["detected_at"],
                recovered_at=item["recovered_at"], oldest_pending=oldest, reminder=reminder)


def official_page(page):
    url = urlsplit(page.url)
    return url.scheme == "https" and url.hostname == HOST


async def view(page, selector):
    return await page.evaluate(PAGE_STATE, [selector, CAPTCHA_INPUT])


async def require_unblocked(page, selector):
    state = await view(page, selector)
    if state["captcha"]:
        raise FujianCaptchaRequired()
    return state


class FujianSession:
    def __init__(self, channels, profile=None):
        self.channels = channels
        self.profile = profile or ROOT / "data" / "fj-cg-browser"
        self.lock = asyncio.Lock()
        self.playwright = self.context = self.page = None
        self.notification_ready = asyncio.Event()
        self.reusable_channel = None
        self.verified_first_page = None

    def page_available(self):
        return self.page is not None and not self.page.is_closed() and official_page(self.page)

    async def browser_page(self):
        if self.context is None:
            from playwright.async_api import async_playwright
            if self.playwright is None:
                self.playwright = await async_playwright().start()
            self.context = await self.playwright.chromium.launch_persistent_context(self.profile, headless=False)
            self.context.on("close", self.context_closed)
        if not self.page or self.page.is_closed():
            self.page = next((p for p in self.context.pages if official_page(p)), None)
            if self.page is None:
                self.page = next(iter(self.context.pages), None) or await self.context.new_page()
            self.page.on("close", self.page_closed)
        return self.page

    def page_closed(self, page):
        if page is self.page:
            self.page = None
            self.reusable_channel = None
            self.verified_first_page = None
            with connection() as db:
                db.execute("UPDATE source_verifications SET opened_at=NULL WHERE source=? AND recovered_at IS NULL",
                           (SOURCE,))

    def context_closed(self, context):
        if context is self.context:
            self.context = None

    async def close(self):
        try:
            if self.context is not None:
                await self.context.close()
        finally:
            if self.playwright is not None:
                await self.playwright.stop()

    async def wait_view(self, page, channel, *, menu=None, previous_rows=None, require_result=True):
        state = {"menu": "", "rows": []}
        try:
            async with asyncio.timeout(12):
                while True:
                    state = await require_unblocked(page, channel["selector"])
                    changed = not previous_rows or state["rows"] != previous_rows
                    if ((not menu or state["menu"] == menu) and state["menu"] and not state["loading"] and
                            (not require_result or ((state["rows"] or state["empty"]) and changed))):
                        return state
                    await asyncio.sleep(0.2)
        except TimeoutError as exc:
            actual = state["menu"] or "未识别"
            raise ValueError(f"福建政采栏目加载超时（当前栏目：{actual}，结果条数：{len(state['rows'])}）") from exc

    async def load_entry(self, page, channel):
        response = await page.goto(channel["url"], wait_until="commit", timeout=20000)
        if response and response.status >= 400:
            raise ValueError(f"福建政采入口 HTTP {response.status}")
        if not official_page(page):
            raise ValueError("福建政采入口未返回官网页面")
        return await self.wait_view(page, channel, require_result=False)

    async def select_menu(self, page, channel):
        action = channel["actions"][0]
        state = await require_unblocked(page, channel["selector"])
        await page.locator(action["scope"]).get_by_text(action["text"], exact=True).first.click(timeout=7000)
        return await self.wait_view(page, channel, menu=action["text"], previous_rows=state["rows"])

    async def prepare(self, key, channel, refresh):
        page = self.page if self.page_available() else await self.browser_page()
        snapshot = self.verified_first_page
        if refresh and snapshot and snapshot[0] == key and snapshot[1] is page:
            self.verified_first_page = None
            self.reusable_channel = None
            return page, snapshot[2]
        existing = self.page_available()
        state = (await self.wait_view(page, channel, require_result=False) if existing
                 else await self.load_entry(page, channel))
        menu = channel["actions"][0]["text"]
        if state["menu"] != menu:
            state = await self.select_menu(page, channel)
        elif state["page"] > 1:
            await require_unblocked(page, channel["selector"])
            await page.locator(".el-pager li").get_by_text("1", exact=True).first.click(timeout=7000)
            state = await self.wait_view(page, channel, menu=menu, previous_rows=state["rows"])
        elif refresh and existing and self.reusable_channel != key:
            await require_unblocked(page, channel["selector"])
            query = page.locator("form.formState button").filter(has_text=re.compile(r"^\s*查询\s*$"))
            await query.first.click(timeout=7000)
            state = await self.wait_view(page, channel, menu=menu)
        else:
            state = await self.wait_view(page, channel, menu=menu)
        self.reusable_channel = None
        return page, state

    def challenged(self, db, key):
        verification_id = record_challenge(db, key)
        self.notification_ready.set()
        LOG.info("人工验证通知唤醒：验证 %s，栏目 %s", verification_id, key)
        self.reusable_channel = None
        self.verified_first_page = None

    async def open_verification(self, verification_id):
        async with self.lock:
            with connection() as db:
                item = active_verification(db)
            if item is None or item["id"] != verification_id:
                raise VerificationChanged("此验证已结束，请刷新采集状态")
            channel = self.channels[item["channel"]]
            existing = self.page_available()
            page = self.page if existing else await self.browser_page()
            if not existing:
                try:
                    await self.load_entry(page, channel)
                except FujianCaptchaRequired:
                    pass
            await page.bring_to_front()
            with connection() as db:
                db.execute("UPDATE source_verifications SET opened_at=? WHERE id=?", (stamp(), verification_id))

    async def observe(self):
        if self.lock.locked() or not self.page_available():
            return
        async with self.lock:
            with connection() as db:
                item = active_verification(db)
            if item is None or not self.page_available():
                return
            channel = self.channels[item["channel"]]
            page = self.page
            state = await view(page, channel["selector"])
            if (state["captcha"] or state["loading"] or state["menu"] != channel["actions"][0]["text"]
                    or not (state["rows"] or state["empty"])):
                return
            if state.get("page") == 1:
                self.verified_first_page = (item["channel"], page, state)
            self.reusable_channel = item["channel"]
            at = stamp()
            with connection() as db:
                db.execute("BEGIN IMMEDIATE")
                updated = db.execute("""UPDATE source_verifications SET recovered_at=?, reminder_cancelled_at=
                    CASE WHEN reminder_sent_at IS NULL THEN ? ELSE NULL END WHERE id=? AND recovered_at IS NULL""",
                           (at, at, item["id"]))
                if updated.rowcount:
                    db.execute("""INSERT OR IGNORE INTO source_verification_confirmations(verification_id,next_try)
                        VALUES(?,?)""", (item["id"], at))
                    if not item["reminder_sent_at"]:
                        LOG.info("待验证提醒取消：验证 %s 已恢复", item["id"])
                    self.notification_ready.set()
                db.execute("""UPDATE channels SET data=json_patch(data,
                    '{"next_at":"","status":"已恢复采集","error":"","error_type":""}')
                    WHERE id=?""", (item["channel"],))
                db.execute("""UPDATE backfill_jobs SET next_try=?,error=NULL WHERE channel=? AND error=?""",
                           (at, item["channel"], str(FujianCaptchaRequired())))

def reminder_result(db, item, error):
    if error:
        delay = min(30 * 2 ** min(item["reminder_attempts"], 7), 3600)
        db.execute("""UPDATE source_verifications SET reminder_attempts=reminder_attempts+1,
            reminder_next_try=?,reminder_error=? WHERE id=? AND recovered_at IS NULL""",
                   (stamp(now() + timedelta(seconds=delay)), error[:120], item["id"]))
    else:
        db.execute("""UPDATE source_verifications SET reminder_attempts=reminder_attempts+1,
            reminder_sent_at=?,reminder_error=NULL,reminder_cancelled_at=NULL WHERE id=?""", (stamp(), item["id"]))
