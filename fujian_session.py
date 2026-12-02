import asyncio
import logging
import re
from datetime import datetime, timedelta
from time import monotonic
from urllib.parse import urlsplit

from playwright.async_api import Error as PlaywrightError, TimeoutError as PlaywrightTimeout

from storage import ROOT, TZ, connection, stamp, now
from source_validator import CollectionPaused, FUJIAN_VERIFICATION_HOST as HOST, effective_enabled

SOURCE = "fj-cg"
LOG = logging.getLogger("monitor")
CAPTCHA_INPUT = '#verifycode, input[placeholder="请输入验证码"]'
PAGE_STATE = r"""([selector, captchaInput, handoff, markProbe]) => {
  const visible = el => el && el.getClientRects().length && getComputedStyle(el).visibility === 'visible';
  const currentMenu = () => [...document.querySelectorAll('.el-menu-item.is-active')]
    .find(visible)?.innerText.trim() || '';
  const watch = window.__tenderVerification ??= (() => {
    const tracker = {rows: 0, empty: 0, blocked: null, manual: null};
    const touches = (node, selector) => {
      const el = node.nodeType === 1 ? node : node.parentElement;
      return Boolean(el?.closest(selector) || (node.nodeType === 1 && node.querySelector(selector)));
    };
    new MutationObserver(records => {
      for (const record of records) {
        const changed = [...record.addedNodes, ...record.removedNodes];
        if (record.type !== 'attributes' && (touches(record.target, '.el-table__body tbody') ||
            changed.some(node => touches(node, '.el-table__body tbody')))) tracker.rows++;
        if (record.type !== 'attributes' && ((record.target.nodeType === 1 ? record.target : record.target.parentElement)
            ?.closest('.el-table__empty-text') ||
            changed.some(node => touches(node, '.el-table__empty-text')))) tracker.empty++;
      }
    }).observe(document.documentElement, {subtree: true, childList: true, characterData: true});
    document.addEventListener('input', event => {
      const manual = tracker.manual;
      if (event.isTrusted && manual && currentMenu() === manual.menu &&
          event.target.matches?.(captchaInput) && visible(event.target)) {
        manual.typed = event.inputType?.startsWith('insert') || false;
        manual.submission = null;
      }
    }, true);
    const submit = event => {
      const manual = tracker.manual;
      if (!event.isTrusted || !manual?.typed || currentMenu() !== manual.menu) return;
      const button = event.target.closest?.('button, input[type=submit]');
      const form = event.target.closest?.('form');
      const isQuery = event.type === 'click' &&
        (form?.matches('.formState') || button?.closest('.el-dialog') ||
          [...document.querySelectorAll(captchaInput)].some(visible)) &&
        /^(查询|确认|确定|验证)$/.test((button?.textContent || button?.value || '').trim());
      const isEnter = event.type === 'keydown' && event.key === 'Enter' && !event.isComposing &&
        event.target.matches?.(captchaInput);
      if (!isQuery && !isEnter && !(event.type === 'submit' &&
          (form?.matches('.formState') || form?.querySelector(captchaInput)))) return;
      manual.typed = false;
      manual.submission = {at: Date.now(), rows: tracker.rows, empty: tracker.empty};
    };
    document.addEventListener('click', submit, true);
    document.addEventListener('submit', submit, true);
    document.addEventListener('keydown', submit, true);
    return tracker;
  })();
  if (handoff && watch.manual?.id !== handoff[0]) {
    if (watch.manual?.id === null && watch.manual.menu === handoff[1]) watch.manual.id = handoff[0];
    else watch.manual = {id: handoff[0], menu: handoff[1], typed: false, submission: null};
  }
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
  const menu = currentMenu();
  const modal = inputs.some(el => !el.closest('form.formState'));
  const rejected = /验证码.{0,8}(错误|有误|无效|过期|必填|不能为空)/.test(warnings);
  const captcha = modal || rejected || (inputs.length > 0 && blocked);
  if (captcha && menu && watch.manual?.menu !== menu)
    watch.manual = {id: null, menu, typed: false, submission: null};
  const emptyResult = /^(暂无数据|暂无记录|无数据|无记录|未查询到(?:相关)?数据|没有查询到(?:相关)?数据)[。！!]?$/.test(empty);
  const loading = [...document.querySelectorAll('.el-table .el-loading-mask')].some(visible);
  const manualPending = watch.manual?.menu === menu && Boolean(watch.manual.typed || watch.manual.submission);
  const probe = markProbe === menu && !captcha && !loading && !manualPending &&
    [...document.querySelectorAll('form.formState button')].find(button =>
      visible(button) && !button.disabled && /^查询$/.test(button.innerText.trim()));
  const signature = JSON.stringify(rows);
  if ((captcha || probe) && menu) {
    watch.blocked = {menu, rows: watch.rows, empty: watch.empty, signature};
    if (watch.manual?.menu === menu && rejected)
      watch.manual.submission = null;
  }
  const previous = watch.blocked;
  const submission = watch.manual?.submission;
  const fresh = previous?.menu === menu &&
    ((rows.length && (watch.rows > previous.rows || signature !== previous.signature)) ||
     (emptyResult && watch.empty > previous.empty));
  const manualFresh = submission && watch.manual.menu === menu &&
    ((rows.length && watch.rows > submission.rows) || (emptyResult && watch.empty > submission.empty));
  if (probe) probe.click();
  return {
    captcha, menu, modal, fresh: Boolean(fresh), manualId: manualFresh ? watch.manual.id : null,
    manualAt: manualFresh ? submission.at : null, manualPending,
    loading,
    rows, invalidRows,
    empty: emptyResult,
    page: Number([...document.querySelectorAll('.el-pager li.active, .el-pager [aria-current=page]')]
      .find(visible)?.textContent) || 1
  };
}"""


class FujianCaptchaRequired(ValueError):
    def __init__(self):
        super().__init__("福建省政府采购网需要人工验证码")


class VerificationChanged(ValueError):
    pass


def active_verification(db, keys=None):
    rows = db.execute("""SELECT * FROM source_verifications
        WHERE source=? AND recovered_at IS NULL ORDER BY opened_at IS NULL, opened_at DESC, id""", (SOURCE,))
    return next((row for row in rows if keys is None or row["channel"] in keys), None)


def record_challenge(db, key, keys=None, *, new_window=False):
    if active := active_verification(db, keys):
        return active["id"]
    at = stamp()
    pending = pending_latest(db, keys)
    if pending and pending["channel"] == key and not new_window:
        db.execute("""UPDATE source_verifications SET recovered_at=NULL,opened_at=NULL,
            reminder_cancelled_at=NULL WHERE id=? AND NOT EXISTS
            (SELECT 1 FROM source_verifications WHERE source=? AND channel=? AND recovered_at IS NULL)""",
                   (pending["id"], SOURCE, key))
    db.execute("""INSERT OR IGNORE INTO source_verifications
        (source,channel,detected_at,reminder_next_try) VALUES(?,?,?,?)""", (SOURCE, key, at, at))
    return active_verification(db, keys)["id"]


def pending_latest(db, keys=None):
    rows = db.execute("""SELECT id,channel,recovered_at,latest_checked_at FROM source_verifications
        WHERE source=? AND recovered_at IS NOT NULL AND latest_checked_at IS NULL
        ORDER BY recovered_at DESC, id DESC""", (SOURCE,))
    return next((row for row in rows if keys is None or row["channel"] in keys), None)


def latest_checked(db, key):
    db.execute("""UPDATE source_verifications SET latest_checked_at=?
        WHERE source=? AND channel=? AND recovered_at IS NOT NULL AND latest_checked_at IS NULL""",
               (stamp(), SOURCE, key))


def verification_status(db, channels, configured):
    affected = [key for key, source, channel in channels if source["id"] == SOURCE and effective_enabled(source, channel)]
    item = active_verification(db, affected) or db.execute(
        "SELECT * FROM source_verifications WHERE source=? ORDER BY id DESC LIMIT 1", (SOURCE,)).fetchone()
    if item is None:
        return None
    labels = {key: channel["name"] for key, _, channel in channels if key in affected}
    is_active = not item["recovered_at"] and item["channel"] in affected
    oldest = min((db.execute("SELECT min(lower_bound) FROM backfill_jobs WHERE channel=?", (key,)).fetchone()[0]
                  for key in affected), key=lambda value: value or "\uffff", default=None)
    reminder = ("已送达" if item["reminder_sent_at"] else "已取消" if item["reminder_cancelled_at"]
                else "未配置飞书" if not configured else "失败待重试" if item["reminder_error"] else "待发送")
    return dict(id=item["id"], active=is_active, state=(("验证已暂停" if not item["recovered_at"] else "已恢复采集") if not is_active else
                "正在验证" if item["opened_at"] else "待人工验证"), trigger_channel=item["channel"],
                trigger_name=labels.get(item["channel"]),
                menu_name=next((channel["actions"][0]["text"] for key, _, channel in channels
                                if key == item["channel"]), None),
                affected_channels=list(labels.values()) if is_active else [], detected_at=item["detected_at"],
                recovered_at=item["recovered_at"], oldest_pending=oldest, reminder=reminder)


def official_page(page):
    url = urlsplit(page.url)
    return url.scheme == "https" and url.hostname == HOST


async def view(page, selector, handoff=None, *, mark_probe=None):
    return await page.evaluate(PAGE_STATE, [selector, CAPTCHA_INPUT, handoff, mark_probe])


async def require_unblocked(page, selector):
    state = await view(page, selector)
    if state["captcha"]:
        raise FujianCaptchaRequired()
    return state


class FujianSession:
    def __init__(self, channels, profile=None, channel_provider=None):
        self._channels = channels
        self.channel_provider = channel_provider
        self.profile = profile or ROOT / "data" / "fj-cg-browser"
        self.lock = asyncio.Lock()
        self.playwright = self.context = self.page = None
        self.notification_ready = asyncio.Event()
        self.reusable_channel = None
        self.verified_first_page = None
        self.block_observation = None
        self.recovery_probe = None
        self.position_probe = None
        self.scan_after_window_close = True
        self.new_window = True

    @property
    def channels(self):
        return self.channel_provider() if self.channel_provider else self._channels

    def ensure_enabled(self, key):
        if key not in self.channels:
            raise CollectionPaused(f"栏目 {key} 已暂停")

    def active(self, db):
        return active_verification(db, self.channels)

    def pending(self, db):
        return pending_latest(db, self.channels)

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
            if self.block_observation and not self.block_observation[3]:
                self.block_observation = None
            self.position_probe = None
            self.scan_after_window_close = True
            self.new_window = True
            self.notification_ready.set()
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
        if self.channel_provider:
            self.ensure_enabled(channel["id"])
        response = await page.goto(channel["url"], wait_until="commit", timeout=20000)
        if response and response.status >= 400:
            raise ValueError(f"福建政采入口 HTTP {response.status}")
        if not official_page(page):
            raise ValueError("福建政采入口未返回官网页面")
        return await self.wait_view(page, channel, require_result=False)

    async def select_menu(self, page, channel):
        action = channel["actions"][0]
        state = await require_unblocked(page, channel["selector"])
        if self.channel_provider:
            self.ensure_enabled(channel["id"])
        await page.locator(action["scope"]).get_by_text(action["text"], exact=True).first.click(timeout=7000)
        return await self.wait_view(page, channel, menu=action["text"], previous_rows=state["rows"])

    async def prepare(self, key, channel, refresh):
        self.ensure_enabled(key)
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
            self.ensure_enabled(key)
            await page.locator(".el-pager li").get_by_text("1", exact=True).first.click(timeout=7000)
            state = await self.wait_view(page, channel, menu=menu, previous_rows=state["rows"])
        elif refresh and existing and self.reusable_channel != key:
            await require_unblocked(page, channel["selector"])
            query = page.locator("form.formState button").filter(has_text=re.compile(r"^\s*查询\s*$"))
            self.ensure_enabled(key)
            await query.first.click(timeout=7000)
            state = await self.wait_view(page, channel, menu=menu)
        else:
            state = await self.wait_view(page, channel, menu=menu)
        self.reusable_channel = None
        return page, state

    def challenged(self, db, key):
        self.ensure_enabled(key)
        verification_id = record_challenge(db, key, self.channels, new_window=self.new_window)
        self.new_window = False
        LOG.info("开始观察验证码阻塞：验证 %s，栏目 %s", verification_id, key)
        self.reusable_channel = None
        self.verified_first_page = None

    def can_remind(self, verification_id):
        return bool(self.block_observation and self.block_observation[0] == verification_id
                    and self.block_observation[3])

    async def restore_verification_page(self, item, channel):
        tick = monotonic()
        if (self.position_probe and self.position_probe[0] == item["id"]
                and tick - self.position_probe[1] < 10):
            return
        self.position_probe = (item["id"], tick)
        try:
            page = self.page if self.page_available() else await self.browser_page()
            await self.position_verification(page, item["channel"], channel)
        except (VerificationChanged, CollectionPaused, PlaywrightError, OSError) as exc:
            LOG.info("验证窗口未自动定位：%s", exc)

    async def position_verification(self, page, key, channel):
        menu = channel["actions"][0]["text"]
        if not official_page(page) or urlsplit(page.url).path != urlsplit(channel["url"]).path:
            try:
                await self.load_entry(page, channel)
            except FujianCaptchaRequired:
                pass
        try:
            async with asyncio.timeout(12):
                while True:
                    self.ensure_enabled(key)
                    state = await view(page, channel["selector"])
                    if state["menu"]:
                        break
                    await asyncio.sleep(0.2)
                if state["menu"] == menu:
                    return
                if state.get("modal"):
                    raise VerificationChanged(f"官网验证码弹窗阻止定位「{menu}」，验证任务仍保留")
                action = channel["actions"][0]
                await page.locator(action["scope"]).get_by_text(menu, exact=True).first.click(timeout=7000)
                while True:
                    self.ensure_enabled(key)
                    state = await view(page, channel["selector"])
                    if state["menu"] == menu:
                        return
                    if state.get("modal"):
                        raise VerificationChanged(f"官网验证码弹窗阻止定位「{menu}」，验证任务仍保留")
                    await asyncio.sleep(0.2)
        except (TimeoutError, PlaywrightTimeout) as exc:
            raise VerificationChanged(f"未能定位官网「{menu}」，请稍后重试") from exc

    async def open_verification(self, verification_id):
        async with self.lock:
            with connection() as db:
                item = self.active(db)
            if item is None or item["id"] != verification_id:
                raise VerificationChanged("此验证已结束，请刷新采集状态")
            channel = self.channels.get(item["channel"])
            if channel is None:
                raise VerificationChanged("此验证所属栏目已暂停")
            page = self.page if self.page_available() else await self.browser_page()
            await self.position_verification(page, item["channel"], channel)
            state = await view(page, channel["selector"], (verification_id, channel["actions"][0]["text"]))
            if not official_page(page) or state["menu"] != channel["actions"][0]["text"]:
                raise VerificationChanged("官网已切换栏目，请重新打开验证窗口")
            self.ensure_enabled(item["channel"])
            await page.bring_to_front()
            with connection() as db:
                db.execute("UPDATE source_verifications SET opened_at=? WHERE id=?", (stamp(), verification_id))

    async def observe(self):
        if self.lock.locked():
            return
        async with self.lock:
            with connection() as db:
                item = self.active(db)
            if item is None:
                self.block_observation = None
                return
            channel = self.channels.get(item["channel"])
            if channel is None:
                return
            key = item["channel"]
            menu = channel["actions"][0]["text"]
            if not self.page_available():
                await self.restore_verification_page(item, channel)
                if not self.page_available():
                    return
            page = self.page
            try:
                state = await view(page, channel["selector"], (item["id"], menu))
            except PlaywrightError:
                if page is not self.page or page.is_closed():
                    self.page_closed(page)
                    return
                raise
            if key not in self.channels or state["menu"] != menu:
                if self.block_observation and not self.block_observation[3]:
                    self.block_observation = None
                if key in self.channels and not item["opened_at"]:
                    await self.restore_verification_page(item, channel)
                return
            if state["captcha"]:
                previous = self.block_observation
                if previous and previous[0] == item["id"] and previous[3]:
                    self.block_observation = (item["id"], page, previous[2], True)
                elif previous and previous[:2] == (item["id"], page):
                    if not previous[3] and monotonic() - previous[2] >= 6:
                        self.block_observation = (*previous[:3], True)
                        self.notification_ready.set()
                else:
                    self.block_observation = (item["id"], page, monotonic(), False)
                return
            self.block_observation = None
            manual_at = state.get("manualAt") if state.get("manualId") == item["id"] else None
            if state["loading"]:
                return
            if not (state["rows"] or state["empty"]) or not (state.get("fresh") or manual_at):
                # A clear warning can leave the old results visible. Check through the
                # normal query control only while the page is still owned by the worker.
                if not item["opened_at"] and not state.get("manualPending") and (self.recovery_probe is None
                        or self.recovery_probe[0] != item["id"]
                        or monotonic() - self.recovery_probe[1] >= 6):
                    self.recovery_probe = (item["id"], monotonic())
                    self.ensure_enabled(key)
                    await view(page, channel["selector"], mark_probe=menu)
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
                    if manual_at:
                        submitted = stamp(datetime.fromtimestamp(manual_at / 1000, TZ))
                        db.execute("""INSERT OR IGNORE INTO source_verification_manual_evidence
                            (verification_id,submitted_at) VALUES(?,?)""", (item["id"], submitted))
                        db.execute("""INSERT OR IGNORE INTO source_verification_confirmations(verification_id,next_try)
                            VALUES(?,?)""", (item["id"], at))
                        LOG.info("已确认人工验证码提交及查询结果：验证 %s，栏目 %s", item["id"], key)
                    if not item["reminder_sent_at"]:
                        LOG.info("待验证提醒取消：验证 %s 已恢复", item["id"])
                    self.notification_ready.set()
                db.execute("""UPDATE channels SET data=json_patch(data,
                    '{"next_at":"","status":"已恢复采集","error":"","error_type":""}')
                    WHERE id=?""", (item["channel"],))
                db.execute("""UPDATE backfill_jobs SET next_try=?,error=NULL WHERE channel=? AND error=?""",
                           (at, item["channel"], str(FujianCaptchaRequired())))
            try:
                await page.evaluate("""id => {
                    const watch = window.__tenderVerification;
                    if (watch?.manual?.id === id) {
                        watch.manual = null;
                        watch.blocked = null;
                    }
                }""", item["id"])
            except PlaywrightError:
                if page is self.page and not page.is_closed():
                    raise

def reminder_result(db, item, error):
    if error:
        delay = min(30 * 2 ** min(item["reminder_attempts"], 7), 3600)
        db.execute("""UPDATE source_verifications SET reminder_attempts=reminder_attempts+1,
            reminder_next_try=?,reminder_error=? WHERE id=? AND recovered_at IS NULL""",
                   (stamp(now() + timedelta(seconds=delay)), error[:120], item["id"]))
    else:
        db.execute("""UPDATE source_verifications SET reminder_attempts=reminder_attempts+1,
            reminder_sent_at=?,reminder_error=NULL,reminder_cancelled_at=NULL WHERE id=?""", (stamp(), item["id"]))
