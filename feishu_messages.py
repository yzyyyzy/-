"""Render TenderMonitor notifications from already resolved event data."""

import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from urllib.parse import urlsplit

from storage import TZ, business_changes, deadline_value, encode

MAX_PAYLOAD_BYTES = 16 * 1024
FORMAL_KINDS = {"招标", "竞争性磋商", "询价"}
STATUS_HEADINGS = {"暂停": "项目暂停", "恢复": "项目恢复", "终止": "项目终止"}


def display_amount(value):
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        return "待核"
    if not amount.is_finite():
        return "待核"
    unit = "万元" if abs(amount) >= 10_000 else "元"
    if unit == "万元":
        amount /= 10_000
    number = f"{amount:,f}"
    return (number.rstrip("0").rstrip(".") if "." in number else number) + unit


def beijing_time(value):
    time = datetime.fromisoformat(value)
    return time.astimezone(TZ) if time.tzinfo else time.replace(tzinfo=TZ)


def display_time(value, *, date_only=False, deadline=False):
    if not value:
        return "待核"
    try:
        if len(value) == 10 or date_only:
            day = date.fromisoformat(value[:10]).isoformat()
            return day + ("（时间待核）" if deadline else "")
        time = beijing_time(value)
    except (TypeError, ValueError):
        return "待核"
    return time.strftime("%Y-%m-%d %H:%M:%S" if time.second else "%Y-%m-%d %H:%M")


def display_deadline(value):
    return display_time(value, deadline=True)


def display_remaining(deadline, clock):
    minutes = max(0, int((beijing_time(deadline) - clock).total_seconds()) // 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"约 {hours} 小时 {minutes} 分"
    return f"约 {minutes} 分钟" if minutes else "不足 1 分钟"


def short_text(value, limit, *, stops="。！？；，"):
    # Keep scraped strings on one line and disable Feishu's mention markup.
    text = " ".join(str(value or "").split()).replace("<", "＜").replace(">", "＞")
    if len(text) <= limit:
        return text
    end = max((text.rfind(char, limit // 2, limit) for char in stops), default=-1)
    return text[:end + 1 if end >= 0 else limit - 1].rstrip() + "…"


def known_line(label, value):
    return [f"{label}：{short_text(value, 100)}"] if value and value != "待核" else []


def amount_line(label, value, *, required=False):
    displayed = display_amount(value)
    return [f"{label}：{displayed}"] if required or displayed != "待核" else []


def procurement_excerpt(item):
    for raw in (item.get("content") or "").splitlines():
        match = re.fullmatch(
            r"\s*(?:采购需求|采购内容|简要规格描述(?:或项目基本概况介绍、用途)?)\s*[：:]\s*(.+)", raw)
        if match:
            excerpt = match[1].strip()
            if (len(excerpt) >= 12 and not re.search(
                    r"浏览次数|返回首页|发布时间|点击(?:查看|下载)|https?://|\||^详见|^以.*为准|^（?包括但不限于", excerpt,
                    re.IGNORECASE)):
                return ["采购内容摘录", short_text(excerpt, 120)]
    return []


def package_label(row):
    name = short_text(row["package"], 60)
    return name if name.startswith(("包", "分包", "标项", "标包", "合同包", "采购包")) else "分包" + name


def package_preview(item):
    rows = []
    for package in item.get("package_budgets") or ():
        amount, ceiling = display_amount(package.get("amount")), display_amount(package.get("ceiling"))
        fields = []
        if amount != "待核":
            fields.append(amount)
        if ceiling != "待核":
            fields.append("最高限价 " + ceiling)
        if fields:
            rows.append(f"{package_label(package)}：" + " · ".join(fields))
    return [f"分包金额（已提取 {len(rows)} 个，展示前 {min(3, len(rows))} 个）", *rows[:3]] if rows else []


def change_details(item):
    changes = item.get("changes") or {}
    fields = {}
    for old_label, label, formatter in (
        ("递交截止", "递交截止", display_deadline),
        ("预算", "项目预算", display_amount),
        ("最高限价", "最高限价", display_amount),
    ):
        before, after = changes.get(old_label, (None, None))
        if before is not None and after is not None and before != after:
            old, new = formatter(before), formatter(after)
            if "待核" not in (old, new):
                fields[label] = f"{label}：{old} → {new}"
    before, after = changes.get("分包金额", (None, None))
    packages = business_changes({"package_budgets": before}, {"package_budgets": after}).get("分包金额")
    package_lines = []
    if packages:
        for old, new in zip(*packages):
            for key, label in (("amount", "预算"), ("ceiling", "最高限价")):
                if key in new:
                    package_lines.append(f"{package_label(new)}{label}：{display_amount(old[key])} → {display_amount(new[key])}")
    return fields, package_lines


def status_change(item):
    before, after = (item.get("changes") or {}).get("状态", (None, None))
    return (before or "正常采购", after) if after and before != after else None


def has_business_change(item):
    fields, packages = change_details(item)
    return bool(fields or packages or status_change(item))


def sections(*groups):
    lines = []
    for group in groups:
        if group:
            if lines:
                lines.append("")
            lines.extend(group)
    return lines


def feishu_lines(kind, item, *, source_name=None, clock=None, compact=False, excerpt=True, package_limit=None):
    url = original_url(item)
    link = [f"查看原文：{url}"] if url else []
    footer = link if compact else [*known_line("来源", source_name), *link]
    identity = [] if compact else [*known_line("地区", item.get("region")), *known_line("采购单位", item.get("buyer"))]
    title = short_text(item.get("title"), 100, stops="。！？；，、")
    deadline = display_deadline(deadline_value(item))
    published = display_time(item.get("published"), date_only=item.get("published_precision") == "date")
    publication = [] if compact else known_line("发布时间", published)

    if kind in ("项目变更", "采购阶段更新"):
        fields, packages = change_details(item)
        status = status_change(item)
        stage = kind == "采购阶段更新"
        if not (stage or status or fields or packages):
            return []
        heading = STATUS_HEADINGS.get(status[1], kind) if status and not stage else kind
        focus = []
        if stage:
            focus.append("公告阶段：采购意向 → 正式采购")
        if status:
            focus.append(f"项目状态：{short_text(status[0], 30)} → {short_text(status[1], 30)}")
        differences = [*fields.values(), *packages[:package_limit]]
        if package_limit is not None and len(packages) > package_limit:
            differences.append(f"其余 {len(packages) - package_limit} 项分包金额变化见原文")
        snapshot = []
        if "递交截止" not in fields:
            if stage or (not status and not compact):
                snapshot.append(f"递交截止：{deadline}")
            elif status and status[1] in ("暂停", "恢复") and not compact and deadline != "待核":
                snapshot.append(f"原递交截止：{deadline}，以{status[1]}公告为准")
        if "项目预算" not in fields and (stage or (not compact and (not status or status[1] == "终止"))):
            snapshot.extend(amount_line("项目预算", item.get("budget"), required=stage))
        if stage and "最高限价" not in fields and not compact:
            snapshot.extend(amount_line("最高限价", item.get("ceiling")))
        updates = ["本次变更", *differences] if differences else []
        if not updates:
            return sections([f"【{heading}】", title], [*focus, *snapshot, *identity, *(publication if stage else [])], footer)
        return sections([f"【{heading}】", title], focus, updates, [*snapshot, *identity, *(publication if stage else [])], footer)

    if kind == "截止预警":
        remaining = [f"剩余时间：{display_remaining(item['deadline'], clock)}"] if clock and item.get("deadline") else []
        budget = [] if compact else amount_line("项目预算", item.get("budget"))
        return sections(["【递交截止预警】", title], [*remaining, f"递交截止：{deadline}"], [*budget, *identity], footer)

    notice_kind = item.get("kind")
    intent = notice_kind == "采购意向"
    heading = "采购意向" if intent else f"新采购公告 · {notice_kind}" if notice_kind in FORMAL_KINDS else kind
    core = [f"递交截止：{deadline}"] if not intent or deadline != "待核" else []
    core.extend(amount_line("项目预算", item.get("budget"), required=True))
    if not compact:
        core.extend(amount_line("最高限价", item.get("ceiling")))
    expected = str(item.get("expected") or "").strip()
    if intent and re.fullmatch(r"20\d{2}(?:[-./](?:0?[1-9]|1[0-2])|年\s*(?:0?[1-9]|1[0-2])\s*月)", expected):
        core.append("预计采购时间：" + expected)
    return sections([f"【{heading}】", title], [*core, *identity, *publication],
                    procurement_excerpt(item) if excerpt and not compact else [],
                    [] if compact else package_preview(item), footer)


def verification_reminder_lines(menu, detected_at, oldest_pending):
    menu = short_text(menu, 100)
    details = [*known_line("触发栏目", menu), f"发现时间：{display_time(detected_at)}",
               *known_line("福建省站最早待补时间", display_time(oldest_pending))]
    return sections(["【需人工验证】", "福建省政府采购网"], details, [
        "请在运行 TenderMonitor 的电脑上操作",
        "1. 打开本机后台 http://127.0.0.1:8765/",
        "2. 在「采集状态」找到对应栏目，点击「打开验证窗口」",
        f"3. 在官网「{menu}」栏目输入验证码，点击「查询」",
    ])


def fit_feishu_lines(kind, item, *, source_name, clock, fits=None):
    def render(**options):
        return feishu_lines(kind, item, source_name=source_name, clock=clock, **options)

    if fits is None:
        def fits(lines):
            return len(encode("\n".join(lines)).encode()) <= MAX_PAYLOAD_BYTES - 128

    lines = render()
    if fits(lines):
        return lines
    lines = render(excerpt=False)
    if fits(lines):
        return lines
    lines = render(compact=True)
    if fits(lines):
        return lines
    if kind in ("项目变更", "采购阶段更新"):
        _, packages = change_details(item)
        lower, upper = 0, len(packages)
        while lower < upper:
            middle = (lower + upper + 1) // 2
            if fits(render(compact=True, package_limit=middle)):
                lower = middle
            else:
                upper = middle - 1
        lines = render(compact=True, package_limit=lower)
        if fits(lines):
            return lines
    raise ValueError("飞书消息超过允许大小")


def original_url(item):
    url = item.get("source_url") or item.get("url")
    if not isinstance(url, str) or re.search(r"[\s\x00-\x1f\x7f\\]", url):
        return None
    try:
        parts = urlsplit(url)
        if (parts.scheme in ("http", "https") and parts.hostname and parts.username is None
                and (parts.port is None or parts.port > 0)):
            return url
    except ValueError:
        pass
    return None


def text_node(value):
    return {"tag": "text", "text": value or " "}


def link_node(url):
    return {"tag": "a", "text": "查看原文", "href": url}


def post_content(title, paragraphs):
    return {"post": {"zh_cn": {"title": title, "content": paragraphs}}}


def feishu_payload(message, timestamp, signature):
    kind = "post" if isinstance(message, dict) else "text"
    content = message if kind == "post" else {"text": "\n".join(message)}
    return {"timestamp": timestamp, "sign": signature, "msg_type": kind, "content": content}


def fits_post(message):
    return len(encode(feishu_payload(message, "0" * 10, "0" * 44)).encode()) <= MAX_PAYLOAD_BYTES


def fit_feishu_post(kind, item, *, source_name, clock):
    url = original_url(item)

    def render(lines):
        title, *body = lines
        paragraphs = [[text_node(line)] for line in body]
        if url and body and body[-1] == f"查看原文：{url}":
            link = [link_node(url)]
            paragraphs[-1] = link if fits_post(post_content(title, [link])) else [text_node("原文链接过长")]
        return post_content(title, paragraphs)

    return render(fit_feishu_lines(kind, item, source_name=source_name, clock=clock,
                                    fits=lambda lines: fits_post(render(lines))))


def verification_confirmation_lines(menu, recovered_at):
    return sections(["【验证已恢复】", "福建省政府采购网"],
                    [*known_line("验证栏目", menu), f"恢复时间：{display_time(recovered_at)}"],
                    ["已确认官网返回查询结果。", "接下来先检查最新公告，再继续补采。"])
