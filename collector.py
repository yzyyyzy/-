import asyncio
import io
import json
import re
from contextlib import contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
from urllib.parse import parse_qs, quote, unquote, urlencode, urljoin, urlsplit, urlunsplit

import httpx
import runtime_observation as observation
from bs4 import BeautifulSoup
from pypdf import PdfReader

from fujian_session import CAPTCHA_INPUT, HOST, PAGE_STATE, FujianCaptchaRequired, require_unblocked
from notice_fields import merge_attachment, parse_fields, text_from
from storage import ROOT, TZ, norm, now, stamp
from source_validator import CollectionPaused, DATED_PROCUREMENT, collection_guard, effective_enabled, read_sources

DATE = r"20\d{2}[年./-]\d{1,2}[月./-]\d{1,2}日?(?:[ T　]+\d{1,2}[:：]\d{2}(?::\d{2})?)?"
LABELS = [("终止", r"终止(?:[（(]废标[）)])?公告|废标公告|流标公告|取消采购公告"), ("更正", r"更正公告|变更公告|澄清公告|补充公告|更正事项"),
          ("采购意向", r"采购意向"), ("竞争性磋商", r"竞争性磋商"), ("询价", r"询价公告|询价采购|询价比价通知书"),
          ("招标", r"招标公告|采购公告|公开招标|采购\s*/\s*(?:资格预审|资审)公告")]
NEXT = re.compile(r"^(下一页|下页|下一頁|Next|›|»)$", re.I)
EXCLUDED_LIST_TITLE = re.compile(r"中标公告|中标结果|成交公告|成交结果|结果公示|中标候选|采购合同")
CATEGORY = re.compile(r"采购公告|采购意向|更正公告|交易公告|交易信息|交易公开|招标公告|竞争性磋商|询价公告")
DETAIL = re.compile(r"/(?:t20\d+_|detail|noticeDetail|bulletinDetail|information/deal/html/)|/20\d{2}(?:\d{4})?/|/content/|[?&](?:articleId|bulletinId|noticeId)=|[a-f0-9]{8}-[a-f0-9]{4}|20\d{8,}\.html", re.I)


def check_collection(fetcher):
    guard = getattr(fetcher, "collection_guard", None)
    if guard:
        guard()


@contextmanager
def recovery_channel(fetcher, key):
    current = getattr(fetcher, "collection_guard", None)
    if not current or not key:
        yield
        return
    target = collection_guard(key)

    def check():
        current()
        target()

    fetcher.collection_guard = check
    try:
        yield
    finally:
        fetcher.collection_guard = current


def url_for(base, link):
    parts = urlsplit(urljoin(base, link))
    if parts.scheme not in ("http", "https") or not parts.hostname or parts.username:
        return ""
    fragment = parts.fragment if parts.fragment.startswith(("/", "!")) else ""
    query = "&".join(part for part in parts.query.split("&") if not part.startswith("utm_"))
    if "articleId=" in query:
        query = re.sub(r"(articleId=)([^&]+)", lambda m: m[1] + quote(unquote(m[2]), safe=""), query)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, fragment))


def plain(value):
    return " ".join(str(value or "").split())


def timestamp(value, require_time=False):
    match = re.search(DATE, value or "")
    if not match:
        return None
    numbers = [int(n) for n in re.findall(r"\d+", match[0])]
    if require_time and len(numbers) < 5:
        return None
    try:
        return stamp(datetime(*numbers, tzinfo=TZ))
    except ValueError:
        return None


def within(value, cutoff, until=None):
    if not value:
        return True
    date = datetime.fromisoformat(value)
    if date.time() == datetime.min.time():
        return date.date() >= cutoff.date() and (until is None or date.date() <= until.date())
    return date >= cutoff and (until is None or date <= until)


def classify(text):
    if re.search(r"中标公告|中标结果|成交公告|成交结果|结果公示|中标候选", text):
        return None
    return next((label for label, pattern in LABELS if re.search(pattern, text)), None)


def field(text, labels, size=150):
    match = re.search(rf"(?:{labels})[ \t]*[：:][ \t]*([^\n]{{1,{size}}})", text)
    return match[1].strip() if match else ""


def row_container(node, channel):
    container = node.find_parent(class_=channel["row_class"]) if channel.get("row_class") else None
    return container or node.find_parent(["li", "tr"]) or (node if channel.get("title_selector") else node.parent)


def list_date(node, channel):
    container = row_container(node, channel)
    selector = channel.get("published_selector")
    published = container.select_one(selector) if selector else container
    return plain(published.get_text(" ", strip=True)) if published else ""


def buyer_from(text):
    buyer = field(text, r"采购人(?:名称)?|采购单位|招标人")
    if not buyer:
        match = re.search(r"采购人(?:信息)?[：:]?[^\n]*\n(?:[^\n]*\n){0,2}?(?:名\s*称|采购单位)\s*[:：]\s*([^\n]+)", text)
        buyer = match[1] if match else ""
    if not buyer:
        match = re.search(r"(?:招标人|采购人|采购单位)为\s*([^\n，。；,;]{2,70})", text)
        buyer = match[1].strip() if match else ""
    return buyer


def extract(html, row, region, body_selector=None, *, body=None):
    soup = html if isinstance(html, BeautifulSoup) else BeautifulSoup(html, "html.parser")
    title_tag = soup.select_one(".c-article-title, .vT_detail_header h2, article h1, h1")
    headline = plain(title_tag.get_text() if title_tag else "")
    title = headline if headline and headline not in (
        "采购公告", "变更公告", "更正公告", "澄清公告", "交易信息", "公告详情", "详情信息"
    ) else row["title"]
    kind = row["kind"] if row.get("fixed_kind") else classify(title) or row.get("kind")
    if not kind:
        raise ValueError("详情未识别公告类别")
    status = "终止" if kind == "终止" else ""
    status_title = re.search(r"(暂停|中止|恢复)(?:采购|招标|交易)?(?:活动)?(?:的)?(?:公告|通知)$"
                             r"|(?:采购|招标|交易)(暂停|中止|恢复)(?:公告|通知)$", title)
    if status_title and kind != "终止":
        status = "恢复" if "恢复" in status_title.groups() else "暂停"
        kind = "更正"
    body = body if body is not None else soup.select_one(body_selector) if body_selector else None
    if body_selector and not body:
        raise ValueError("公告正文未加载")
    body = body or soup.select_one("#captured-announcement") or soup.select_one(
        ".vF_detail_content, .vF_detail_main, .article-content, .articleContent, #detail_content, #content, article, main") or soup.body or soup
    tables = [[[plain(cell.get_text(" ", strip=True)) for cell in tr.find_all(("th", "td"), recursive=False)]
               for tr in table.select("tr")] for table in body.select("table")]
    text = text_from(body)
    if len(text) < 30 and not ("采购人" in text or "项目编号" in text):
        raise ValueError("详情正文为空")
    raw_publication = field(soup.get_text("\n", strip=True), "信息发布时间|发布时间|发布日期|公告时间")
    if not timestamp(raw_publication):
        for node in soup.select("time, .pubtime, .vT_detail_header p"):
            value = node.get("datetime") or node.get_text()
            if timestamp(value):
                raw_publication = value
                break
    exact = timestamp(raw_publication, require_time=True)
    row_exact = row.get("published") if row.get("published_precision") == "time" else None
    published = (row.get("published") if row.get("publication_authoritative") else None) or exact or row_exact or timestamp(raw_publication) or row.get("published")
    precision = ("time" if exact or row_exact else "date") if not row.get("publication_authoritative") else row.get("published_precision", "date")
    parsed = parse_fields(text, row["url"], kind=kind, tables=tables)
    buyer = buyer_from(text)
    links = [url_for(row["url"], node["href"]) for node in body.select("a[href]")]
    related = [link for link in links if link and DETAIL.search(link) and not urlsplit(link).path.lower().endswith(".pdf")]
    attachments = list(dict.fromkeys(
        url_for(row["url"], node["href"]) for node in body.select("a[href]")
        if ".pdf" in unquote(node["href"]).lower() or ".pdf" in node.get_text().lower()))
    attachments = [link for link in attachments if link]
    requirement = field(text, "采购需求|采购内容|采购标的", 500)
    if not requirement:
        match = re.search(r"(?:采购需求|采购内容|标的名称)[：:]?\s*\n([\s\S]{15,600}?)(?=\n(?:合同履行期限|本项目|[二三四五六七八九]、)|$)", text)
        requirement = match[1].strip() if match else (text[:1000] if kind not in ("更正", "终止") else "")
    correction = field(text, "更正内容|更正事项|变更内容", 600)
    if kind == "更正" and not correction:
        match = re.search(r"(?:更正内容|变更内容)\s*[：:]?\s*([\s\S]{5,800}?)(?=更正日期|其他补充事宜|$)", text)
        correction = match[1].strip() if match else ""
    location = region or row.get("region")
    if not location:
        location = next((name for name in ("浙江", "福建", "上海", "全国") if name in title or name in buyer), "")
    number_match = re.search(r"(?:原公告的采购项目编号|采购项目编号|项目编号|招标编号|采购编号)\s*(?:[:：]|为)\s*"
                             r"([^\n，；|]{1,150})", text)
    number = number_match[1].strip() if number_match else ""
    number = re.split(r"信息来源\s*[:：]|交易平台\s*[:：]", number, maxsplit=1)[0].strip()
    return dict(url=row["url"], title=title, kind=kind, published=published,
                published_precision=precision,
                body_input_hash=sha256(json.dumps((text, tables, kind), ensure_ascii=False).encode()).hexdigest(),
                buyer=buyer or row.get("buyer", ""), region=location,
                content=requirement, number=number or row.get("number", ""),
                package=field(text, r"合同包号|包号|标包编号|分包编号"), related=related,
                correction=correction, status=status, attachments=attachments,
                expected=field(text, "预计采购时间|预计采购月份") if kind == "采购意向" else "", **parsed)


def list_rows(html, base, channel):
    soup = BeautifulSoup(html, "html.parser")
    entries = {}
    navigation = []
    for node in soup.select(channel.get("selector", "a[href]")):
        href = node.get("href", "")
        if not href and node.get("onclick"):
            target = re.search(r"window\.open\(['\"]([^'\"]+)", node["onclick"])
            href = target[1] if target else ""
        title_node = node.select_one(channel["title_selector"]) if channel.get("title_selector") else node
        if not title_node:
            continue
        title = plain(title_node.get("title") or title_node.get_text())
        url = url_for(base, href)
        if not url or url == base:
            continue
        if NEXT.fullmatch(title):
            navigation.insert(0, url)
            continue
        kind = classify(title)
        if len(title) < (channel.get("min_title", 10) if channel.get("selector") else 10):
            if channel.get("discover") and CATEGORY.search(title):
                navigation.append(url)
            continue
        if channel.get("ccgp") and not urlsplit(url).path.startswith("/cggg/"):
            continue
        excluded = EXCLUDED_LIST_TITLE.search(title)
        fallback = next((mapped for path, mapped in channel.get("kind_by_path", {}).items()
                         if urlsplit(url).path.startswith(path)), channel.get("kind"))
        if excluded or (not kind and not (fallback and (DETAIL.search(url) or channel.get("selector")))):
            continue
        if not DETAIL.search(url) and not channel.get("selector"):
            continue
        container = row_container(node, channel)
        context = plain(container.get_text(" ", strip=True))
        publication = list_date(node, channel)
        dated_path = re.search(r"/(20\d{2})(\d{2})(\d{2})/", url)
        published = timestamp(publication) or (timestamp("-".join(dated_path.groups())) if dated_path else None)
        region = re.search(r"(?:地[域区]|省份)\s*[:：]\s*([^\s]+)", context)
        area = region[1] if region else ""
        if channel.get("national"):
            area = next((name for name in ("浙江", "福建", "上海") if name in area), area)
            code = re.search(r"/(?:a|b)/(\d{2})\d{4}/", url)
            if not area and code:
                area = {"33": "浙江", "35": "福建", "31": "上海"}.get(code[1], "")
            if area not in ("浙江", "福建", "上海", "全国"):
                continue
        buyer = re.search(r"采购人\s*[:：]\s*(.+)$", context)
        number_node = container.select_one(channel["number_selector"]) if channel.get("number_selector") else None
        if not number_node and node.get("onclick") and channel.get("title_selector") == ".cs-span2":
            spans = node.select("span")
            number_node = spans[2] if len(spans) > 2 else None
        number = plain(number_node.get_text()) if number_node else ""
        entries[url] = dict(url=url, title=title, kind=kind or fallback, published=published,
                            published_precision="time" if timestamp(publication, True) else "date", number=number,
                            region=area, buyer=buyer[1] if buyer else "")
    return list(entries.values()), list(dict.fromkeys(navigation))


async def structured_list(fetcher, channel, cutoff, page_limit, cursor, until, on_page):
    adapter = channel["adapter"]
    dated_procurement = adapter in DATED_PROCUREMENT
    if dated_procurement:
        if cursor.get("list_adapter") != adapter:
            reset_checkpoint(cursor)
            cursor.pop("recognized", None)
            cursor.pop("tail", None)
            cursor["list_adapter"] = adapter
        until = until or datetime.fromisoformat(cursor.get("query_end") or stamp())
        cursor["query_end"] = stamp(until)
    seed = channel["url"]
    rows = {}
    if not dated_procurement:
        cursor.pop("blocked", None)
    start = cursor.get("confirmed_page", cursor.get("page", 0))
    signatures = set()
    seen_links = set()
    if "confirmed_page" in cursor:
        page_limit += 1
    for page in range(start, start + page_limit):
        check_collection(fetcher)
        observation.record(channel.get("id", "@unassigned"), "pagination",
                           "checkpoint_reread" if page == cursor.get("confirmed_page") else "structured_request")
        if adapter == "zj-trade":
            response = await fetcher.http.post(urljoin(seed, "/inteligentsearch/rest/esinteligentsearch/getFullTextDataNew"),
                json={"token": "", "pn": page * 12, "rn": 12, "sdt": "", "edt": "", "wd": "", "inc_wd": "",
                      "exc_wd": "", "fields": "title", "cnum": "001", "sort": '{"webdate":"0"}', "ssort": "title",
                      "cl": 200, "terminal": "", "condition": [
                          {"fieldName": field, "isLike": True, "likeType": 2, "equal": value}
                          for field, value in (("categorynum", channel["code"]), ("infoc", "33"))],
                      "time": [{"fieldName": "webdate", "startTime": cutoff.strftime("%Y-%m-%d %H:%M:%S"),
                                "endTime": cursor.get("query_end") or (until.strftime("%Y-%m-%d %H:%M:%S") if until else stamp()[:10] + " 23:59:59")}], "highlights": "", "statistics": None,
                      "unionCondition": None, "accuracy": "", "noParticiple": "0", "searchRange": None, "isBusiness": "1"},
                headers={"Referer": seed, "Origin": urljoin(seed, "/").rstrip("/"), "X-Requested-With": "XMLHttpRequest"})
            response.raise_for_status()
            payload = response.json()
            if "result" not in payload:
                raise ValueError(payload.get("msg", "交易接口未返回结果"))
            result = payload["result"]
            records = result["records"]
            if not isinstance(records, list):
                raise ValueError("交易接口未返回可读列表")
            raw_count, total, size = len(records), structured_total(result.get("totalcount")), 12
            values = []
            for raw in records:
                if not isinstance(raw, dict) or not isinstance(raw.get("linkurl"), str):
                    continue
                title = plain(raw["title"]) if isinstance(raw.get("title"), str) else ""
                link = url_for(seed, raw["linkurl"]) if raw["linkurl"].strip() else ""
                published = timestamp(plain(raw.get("webdate")))
                if title and link and published:
                    values.append(dict(title=title, url=link, published=published))
        elif adapter == "xm-purchase":
            values, total, raw_count = await xiamen_list_page(fetcher, channel, page)
            size = 10
        elif dated_procurement:
            values, done = await dated_procurement_page(fetcher, channel, page, cutoff, until)
        else:
            raise ValueError("未识别的公告采集适配器")
        links = [item["url"] for item in values]
        signature = page_signature(sorted(links) if dated_procurement else links)
        page_error = ""
        if not dated_procurement:
            expected = max(0, min(size, total - page * size))
            if cursor.get("list_total", total) != total or (page and not expected):
                reset_checkpoint(cursor)
                cursor.pop("list_total", None)
                cursor["blocked"] = "结构化列表总数变化或超出末页，待从首屏重新扫描"
                return list(rows.values()), True
            done = (page + 1) * size >= total
            if len(values) != raw_count:
                page_error = "有无效记录"
            elif raw_count != expected:
                page_error = "条数与总数不符"
            elif len(set(links)) != len(links) or seen_links.intersection(links):
                page_error = "返回重复公告"
        if dated_procurement and (signature in signatures or (not values and (not done or page > 0))):
            cursor["blocked"] = "结构化接口重复返回同一页或分页数据缺失"
            return list(rows.values()), True
        anchors_changed = (lost_overlap(cursor, links) if dated_procurement else
                           bool(cursor.get("anchors") and cursor["anchors"] != links))
        if page == start and not page_error and anchors_changed:
            reset_checkpoint(cursor)
            cursor.pop("list_total", None)
            cursor["blocked"] = "列表已变动，待从首屏重新扫描"
            return list(rows.values()), True
        signatures.add(signature)
        seen_links.update(links)
        if not page_error:
            cursor.update(recognized=True, confirmed_page=page, page=page + 1, anchors=links)
            if not dated_procurement:
                cursor["list_total"] = total
        else:
            cursor["blocked"] = f"结构化列表第 {page + 1} 页{page_error}，待重读该页"
            if values:
                cursor["recognized"] = True
        page_rows = []
        for item in values:
            title, link, published = item["title"], item["url"], item.get("published")
            kind = item.get("kind") or classify(title or "") or channel.get("kind")
            if dated_procurement:
                if not cutoff <= datetime.fromisoformat(published) <= until or EXCLUDED_LIST_TITLE.search(title):
                    continue
            else:
                if not within(published, cutoff, until):
                    continue
            if kind and link:
                if link in rows:
                    continue
                precision = "time" if published and published[11:19] != "00:00:00" else "date"
                rows[link] = dict(item, kind=kind, published_precision=item.get("published_precision", precision))
                page_rows.append(rows[link])
        if on_page and (not page_error or page_rows):
            on_page(page_rows)
        if page_error:
            observation.record(channel.get("id", "@unassigned"), "pagination", "structured_no_progress")
            return list(rows.values()), True
        if done:
            return list(rows.values()), False
        await asyncio.sleep(0.25)
    return list(rows.values()), True


def dated_procurement_query(channel):
    seed = channel["url"]
    query = dict(pageSize=15, categoryCode=channel["code"])
    if channel["adapter"] == "zj-procurement":
        query.update(isGov=True, excludeDistrictPrefix=["90", "006011", "H0", "001111"])
    return urljoin(seed, "/portal/category"), query


async def dated_procurement_page(fetcher, channel, page, cutoff, until, *, with_total=False):
    seed = channel["url"]
    endpoint, conditions = dated_procurement_query(channel)
    page_size = conditions["pageSize"]
    shanghai = channel.get("adapter") == "sh-procurement"
    label = "上海政采" if shanghai else "浙江政采"
    query = dict(conditions, pageNo=page + 1, _t=int(now().timestamp()) * 1000,
                 publishDateBegin=cutoff.astimezone(TZ).date().isoformat(),
                 publishDateEnd=until.astimezone(TZ).date().isoformat())
    try:
        check_collection(fetcher)
        response = await fetcher.http.post(endpoint, json=query, headers={"Referer": seed})
        response.raise_for_status()
    except httpx.HTTPError as exc:
        raise ValueError(f"{label}公开列表第 {page + 1} 页请求失败：{exc or type(exc).__name__}") from exc
    try:
        payload = response.json()
        if payload.get("success") is not True:
            raise ValueError
        result = payload["result"]["data"]
        total = result["total"]
        records = result["data"]
        if type(total) is not int or total < 0 or not isinstance(records, list):
            raise ValueError
        if len(records) != min(page_size, max(0, total - page * page_size)):
            raise ValueError
        rows = []
        for raw in records:
            article_id = raw["articleId"]
            title = plain(raw["title"])
            milliseconds = raw["publishDate"]
            if not isinstance(article_id, str) or not article_id.strip() or not title or type(milliseconds) is not int:
                raise ValueError
            published = datetime.fromtimestamp(milliseconds / 1000, TZ)
            if not cutoff.astimezone(TZ).date() <= published.date() <= until.astimezone(TZ).date():
                raise ValueError
            detail_url = url_for(seed, "/site/detail?" + urlencode(dict(
                parentId=137027 if shanghai else 600007, articleId=unquote(article_id))))
            rows.append(dict(url=detail_url, title=title, published=published.isoformat(
                timespec="milliseconds" if milliseconds % 1000 else "seconds"), published_precision="time",
                number=plain(raw.get("projectCode")), buyer=plain(raw.get("purchaseName"))))
    except (AttributeError, KeyError, OSError, OverflowError, TypeError, ValueError) as exc:
        raise ValueError(f"{label}公开列表第 {page + 1} 页数据缺失或日期范围不符") from exc
    if len({row["url"] for row in rows}) != len(rows):
        raise ValueError(f"{label}公开列表第 {page + 1} 页返回重复公告")
    done = (page + 1) * page_size >= total
    return (rows, done, total) if with_total else (rows, done)


def dated_procurement_candidate(item, channel):
    title = item["title"]
    kind = classify(title) or channel.get("kind")
    if kind and not EXCLUDED_LIST_TITLE.search(title):
        return dict(item, kind=kind)


def structured_total(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
        value = int(value)
    if type(value) is not int or value < 0:
        raise ValueError("结构化列表未返回有效总数")
    return value


async def xiamen_list_page(fetcher, channel, page):
    seed = channel["url"]
    data_type = channel["data_type"]
    response = await fetcher.http.post(urljoin(seed, "/prod-api/api/trade/purchase/purchaseList"),
        json=dict(dataType=data_type, tendermode="", pageNum=page + 1, pageSize=10, showRange="", proName=""),
        headers={"Referer": seed})
    response.raise_for_status()
    payload = response.json()
    if payload.get("code") != 200 or not isinstance(payload.get("data"), list):
        raise ValueError("厦门采购公开列表未返回可读数据")
    records = []
    correction = channel["kind"] == "更正"
    for raw in payload["data"]:
        if (not isinstance(raw, dict) or not isinstance(raw.get("projname"), str)
                or not raw["projname"].strip() or any(
                    type(raw.get(key)) not in (str, int) or not str(raw[key]).strip()
                    for key in ("projid", "pubdatetime", "stage"))):
            continue
        published_text = plain(raw.get("publishtime"))
        published = timestamp(published_text)
        if not published:
            continue
        link = "/transactionInfoDetail.html?" + urlencode(dict(tab="政府采购", stage=raw["stage"],
                                                               pubdate=raw["pubdatetime"], projid=raw["projid"]))
        title = plain(raw["projname"])
        number = plain(raw.get("projcode"))
        kind = ("更正" if correction else "竞争性磋商" if "[CS]" in number else "询价" if "[XJ]" in number else
                classify(title) or channel["kind"])
        records.append(dict(url=url_for(seed, link), title=title, kind=kind, number=number,
                            buyer=plain(raw.get("purchasername")), published=published,
                            published_precision="time" if timestamp(published_text, True) else "date",
                            fixed_kind=correction, publication_authoritative=correction))
    return records, structured_total(payload.get("totalNum")), len(payload["data"])


class Fetcher:
    def __init__(self, fujian_session=None, channel_key=None, refresh_listing=True, guard=None):
        self.collection_guard = guard
        self.fujian_session = fujian_session
        self.channel_key = channel_key
        self.refresh_listing = refresh_listing
        self.http = httpx.AsyncClient(timeout=16, follow_redirects=True,
                                     headers={"User-Agent": "LocalTenderMonitor/1.0"})
        self.playwright = None
        self.browser = None
        self.browser_lock = asyncio.Lock()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        try:
            if self.browser:
                await self.browser.close()
        finally:
            if self.playwright:
                await self.playwright.stop()
            await self.http.aclose()

    async def new_page(self):
        async with self.browser_lock:
            if not self.browser:
                from playwright.async_api import async_playwright
                self.playwright = self.playwright or await async_playwright().start()
                self.browser = await self.playwright.chromium.launch()
        return await self.browser.new_page()

    async def page(self, url, render=False, article_frame=False, body_ready=None):
        check_collection(self)
        if not render:
            response = await self.http.get(url)
            response.raise_for_status()
            return response.text, str(response.url)
        page = await self.new_page()
        try:
            check_collection(self)
            response = await page.goto(url, wait_until="domcontentloaded", timeout=18000)
            if response and response.status >= 400:
                raise ValueError(f"浏览器 HTTP {response.status} {url}")
            try:
                await page.wait_for_load_state("networkidle", timeout=3500)
            except Exception as exc:
                from playwright.async_api import TimeoutError
                if not isinstance(exc, TimeoutError):
                    raise
            if body_ready:
                from playwright.async_api import TimeoutError
                try:
                    await page.wait_for_function("""([selector, pattern]) => {
                      return Array.from(document.querySelectorAll(selector)).some(node => {
                        const text = node.innerText || '';
                        return text.trim().length >= 30 && new RegExp(pattern).test(text);
                      });
                    }""", arg=list(body_ready), timeout=9000)
                except TimeoutError:
                    pass
            html = await page.content()
            if article_frame:
                selector = "iframe.content-container-mapFrame, .detailShow iframe[src*='/information/deal/']"
                frame = page.locator(selector).first
                try:
                    await frame.wait_for(state="attached", timeout=7000)
                    handle = await frame.element_handle()
                    document = await handle.content_frame()
                    await document.wait_for_function("document.body && document.body.innerText.trim().length > 80", timeout=8000)
                    await document.locator("a[href]").evaluate_all(
                        "(links) => links.forEach(a => { if (/^https?:/.test(a.href)) a.setAttribute('href', a.href); })")
                    frame_html = await document.locator("body").inner_html()
                except Exception as exc:
                    raise ValueError("公告正文框架未加载") from exc
                html = html.replace("</body>", '<article id="captured-announcement">' + frame_html + '</article></body>', 1)
            return html, page.url
        finally:
            await page.close()

    async def pdf(self, url):
        check_collection(self)
        async with self.http.stream("GET", url) as response:
            response.raise_for_status()
            data = bytearray()
            async for chunk in response.aiter_bytes():
                data.extend(chunk)
                if len(data) > 12_000_000:
                    return ""
        if b"%PDF-" not in data[:1024]:
            return ""
        def read():
            return "\n".join(page.extract_text() or "" for page in PdfReader(io.BytesIO(data)).pages[:12])
        return await asyncio.to_thread(read)


def page_signature(entries):
    return sha256(json.dumps(entries, ensure_ascii=False).encode()).hexdigest()


def lost_overlap(cursor, entries):
    return bool(cursor.get("anchors") and not set(cursor["anchors"]).intersection(entries))


def reset_checkpoint(cursor):
    for key in ("queue", "confirmed_queue", "page", "confirmed_page", "anchors"):
        cursor.pop(key, None)


async def scan_list(fetcher, channel, cutoff, page_limit=30, *, cursor=None, until=None, on_page=None):
    check_collection(fetcher)
    cursor = cursor if cursor is not None else {}
    if channel.get("browser_list"):
        return await browser_list(fetcher, channel, cutoff, page_limit, cursor, until, on_page)
    if channel.get("adapter"):
        return await structured_list(fetcher, channel, cutoff, page_limit, cursor, until, on_page)
    seed = channel["url"]
    queue = [tuple(entry) for entry in cursor.get("confirmed_queue", cursor.get("queue") or [(seed, 0)])]
    if "confirmed_queue" in cursor:
        page_limit += 1
    visited = set()
    signatures = set()
    results = {}
    seed_host = urlsplit(seed).hostname
    incomplete = False
    while queue and len(visited) < page_limit:
        url, depth = queue.pop(0)
        if url in visited or urlsplit(url).hostname != seed_host:
            continue
        visited.add(url)
        observation.record(channel.get("id", "@unassigned"), "pagination", "html_request")
        html, base = await fetcher.page(url)
        rows, links = list_rows(html, base, channel)
        if not rows and channel.get("render"):
            observation.record(channel.get("id", "@unassigned"), "pagination", "html_render_retry")
            html, base = await fetcher.page(url, True)
            rows, links = list_rows(html, base, channel)
        if not rows and not links and (depth or queue or cursor.get("recognized")):
            cursor["queue"] = [(url, depth), *queue]
            cursor["blocked"] = "待扫描分页未识别到公告或分页链接"
            return list(results.values()), True
        entries = [row["url"] for row in rows]
        if len(visited) == 1 and lost_overlap(cursor, entries):
            reset_checkpoint(cursor)
            cursor["blocked"] = "列表已变动，待从首屏重新扫描"
            return list(results.values()), True
        signature = page_signature(entries)
        if rows and signature in signatures:
            cursor["blocked"] = "站点分页重复返回同一页"
            return list(results.values()), True
        if rows:
            signatures.add(signature)
        candidates = [row for row in rows if within(row["published"], cutoff, until)]
        cursor["recognized"] = cursor.get("recognized", False) or bool(rows)
        before_page = [(url, depth), *queue]
        if not rows or any(within(row["published"], cutoff) for row in rows):
            next_links = [link for link in links if urlsplit(link).hostname == seed_host]
            dates = [row["published"] for row in rows]
            passed_cutoff = bool(dates and all(dates) and dates == sorted(dates, reverse=True)
                                 and not within(dates[-1], cutoff))
            for link in next_links:
                if link not in visited and (not channel.get("discover") or depth < 2 or len(links) == 1):
                    queue.append((link, depth + 1))
            if channel.get("ccgp") and rows and not next_links and not passed_cutoff:
                # Published pagination is preferred. A guessed URL can never prove the end.
                next_page = re.sub(r"index(?:_\d+)?\.htm$", f"index_{depth+1}.htm", url)
                if next_page != url:
                    queue.append((next_page, depth + 1))
            incomplete |= not queue and bool(rows) and not passed_cutoff
        if rows or links:
            cursor.update(confirmed_queue=before_page, queue=list(queue), anchors=entries)
            if on_page:
                on_page(candidates)
        results.update((row["url"], row) for row in candidates)
        if rows:
            await asyncio.sleep(0.15)
    if not results and not any(visited):
        raise ValueError("未取得公告列表")
    cursor["queue"] = queue
    if incomplete and not queue:
        cursor["blocked"] = "公开列表没有可续跑的分页链接"
    return list(results.values()), incomplete or bool(queue)


PAGE_ENTRIES = r"""(nodes, stable) => JSON.stringify(nodes.map(node => {
  const href = node.getAttribute('href'), click = node.getAttribute('onclick');
  const id = stable && (href || click || '').match(/\/jyxxzcgg\/\d+\b/);
  return id ? id[0] : [href, click, node.textContent.trim()];
}))"""


def shanghai_notice_path(entry):
    match = re.search(r"/jyxxzcgg/\d+\b", entry)
    return match[0] if match else entry


async def pagination_signature(page, selector, stable=False):
    return await page.locator(selector).evaluate_all(PAGE_ENTRIES, stable)


async def wait_for_page_change(page, selector, signature, stable=False, fujian=False):
    await page.wait_for_function(
        f"""([selector, old, stable, fujian, input]) => {{
          if (fujian) {{
            const state = ({PAGE_STATE})([selector, input]);
            if (state.captcha) return true;
            if (state.loading) return false;
          }}
          const nodes = [...document.querySelectorAll(selector)];
          return nodes.length && ({PAGE_ENTRIES})(nodes, stable) !== old;
        }}""",
        arg=[selector, signature, stable, fujian, CAPTCHA_INPUT], timeout=9500)
    if fujian:
        await require_unblocked(page, selector)


async def advance_page(page, selector, signature, button, stable=False, fujian=False, guard=None):
    if fujian:
        await require_unblocked(page, selector)
    if guard:
        guard()
    await button.click(timeout=7000)
    await wait_for_page_change(page, selector, signature, stable, fujian)


async def numbered_page(page, channel, number):
    scope = channel.get("pager_links", "#paging a, .po-pager li, .el-pager li, .ant-pagination-item:visible, .pager-jump, #pagination li")
    button = page.locator(scope).get_by_text(str(number), exact=True).first
    return button if await button.count() and await button.is_visible() else None


async def seek_page(page, channel, number, fujian=False, guard=None):
    from playwright.async_api import TimeoutError
    if number == 0:
        return True
    selector = channel["selector"]
    stable = channel.get("stable_shanghai_id", False)
    signature = await pagination_signature(page, selector, stable)
    jump = page.locator(channel.get("jump_selector", ".po-pagination__jump input, .el-pagination__jump input, .layui-laypage-skip input")).first
    if await jump.count() and await jump.is_visible():
        try:
            if fujian:
                await require_unblocked(page, selector)
            await jump.fill(str(number + 1), timeout=4000)
            confirm = page.locator(".layui-laypage-skip button").first
            if await confirm.count() and await confirm.is_visible():
                await advance_page(page, selector, signature, confirm, stable, fujian, guard)
            else:
                if fujian:
                    await require_unblocked(page, selector)
                if guard:
                    guard()
                await jump.press("Enter", timeout=4000)
                await wait_for_page_change(page, selector, signature, stable, fujian)
            return True
        except TimeoutError:
            if await pagination_signature(page, selector, stable) != signature:
                return False
    numeric = await numbered_page(page, channel, number + 1)
    if numeric:
        await advance_page(page, selector, signature, numeric, stable, fujian, guard)
        return True
    for index in range(number):
        numeric = await numbered_page(page, channel, index + 2) if channel.get("pager_links") else None
        button = numeric or page.locator(channel["next"]).first
        if not await button.count() or not await button.is_enabled():
            return False
        signature = await pagination_signature(page, selector, stable)
        await advance_page(page, selector, signature, button, stable, fujian, guard)
    return True


async def fujian_row_url(page, row, guard=None):
    popup = None
    try:
        async with page.context.expect_page(timeout=6500) as opened:
            if guard:
                guard()
            await row.click(timeout=6500)
        popup = await opened.value
        await popup.wait_for_url(re.compile(r"^https?://"), wait_until="commit", timeout=12000)
        url = url_for(page.url, popup.url)
        parts = urlsplit(url)
        route = parts.fragment.split("?", 1)[0] if parts.fragment else parts.path
        if (parts.scheme != "https" or parts.hostname != HOST or parts.port not in (None, 443)
                or not re.search(r"/(?:articleDetail|noticeDetail|bulletinDetail|detail)(?:/|$)", route, re.I)):
            raise ValueError("官网未打开可识别的公告详情地址")
        return url
    finally:
        if popup is not None:
            await popup.close()


async def fujian_table_list(page, state, channel, cutoff, page_limit, cursor, until, on_page, guard=None):
    from playwright.async_api import Error as PlaywrightError

    selector = channel["selector"]
    menu = channel["actions"][0]["text"]
    if cursor.get("row_format") != "fujian-table":
        reset_checkpoint(cursor)
        cursor.pop("recognized", None)
        cursor["row_format"] = "fujian-table"
    start = cursor.get("confirmed_page", 0)
    if state["empty"]:
        current = await require_unblocked(page, selector)
        if current["menu"] != menu or not current["empty"] or current["loading"]:
            cursor["blocked"] = "未确认目标栏目的无结果提示"
            return [], True
        if start or cursor.get("anchors"):
            reset_checkpoint(cursor)
            cursor["blocked"] = "原检查点已不存在，待从首屏复核"
            return [], True
        cursor.update(recognized=True, confirmed_page=0, page=1, anchors=[])
        if on_page:
            on_page([])
        return [], False
    page_limit += int("confirmed_page" in cursor)
    async with asyncio.timeout(90):
        located = await seek_page(page, channel, start, fujian=True, guard=guard)
    if not located:
        cursor["blocked"] = "站点分页控件无法定位待补页"
        return [], True

    discovered = {}
    seen = set()
    for page_number in range(start, start + page_limit):
        current = await require_unblocked(page, selector)
        entries = [row[1:] for row in current["rows"]]
        anchors = [page_signature(entry) for entry in entries]
        signature = page_signature(anchors)
        if (current["menu"] != menu or current["page"] != page_number + 1 or current["loading"]
                or not anchors or signature in seen):
            cursor["blocked"] = "未确认目标栏目的分页结果"
            return list(discovered.values()), True
        if page_number == start and lost_overlap(cursor, anchors):
            reset_checkpoint(cursor)
            cursor["blocked"] = "列表已变动，待从首屏重新扫描"
            return list(discovered.values()), True
        seen.add(signature)
        marker = await pagination_signature(page, selector)
        dates = []
        candidates = {}
        retry = cursor.get("fujian_retry") or {}
        resolved = dict(retry["urls"]) if retry.get("signature") == signature else {}
        unresolved = current["invalidRows"]
        try:
            for index, title, publication, buyer, region in current["rows"]:
                published = timestamp(publication)
                if not published:
                    unresolved += 1
                    continue
                dates.append(published)
                kind = classify(title) or channel.get("kind")
                if not kind or EXCLUDED_LIST_TITLE.search(title) or not within(published, cutoff, until):
                    continue
                before = await require_unblocked(page, selector)
                if any(before[key] != current[key] for key in ("menu", "page", "rows", "loading")):
                    unresolved += 1
                    break
                try:
                    index_key = str(index)
                    url = resolved.get(index_key) or await fujian_row_url(page, page.locator(selector).nth(index), guard)
                except (ValueError, PlaywrightError):
                    unresolved += 1
                    continue
                resolved[index_key] = url
                candidates[url] = dict(url=url, title=title, kind=kind, published=published, buyer=buyer,
                                       region=region, published_precision="time" if timestamp(publication, True) else "date")
            after = await require_unblocked(page, selector)
            if any(after[key] != current[key] for key in ("menu", "page", "rows", "loading", "invalidRows")):
                unresolved += 1
        except FujianCaptchaRequired:
            if resolved:
                cursor["fujian_retry"] = dict(signature=signature, urls=resolved)
            if candidates and on_page:
                on_page(list(candidates.values()))
            raise
        discovered.update(candidates)
        if unresolved:
            cursor["blocked"] = f"第 {page_number + 1} 页公告行或详情地址未确认，待重试"
            if resolved:
                cursor["fujian_retry"] = dict(signature=signature, urls=resolved)
            if candidates and on_page:
                on_page(list(candidates.values()))
            return list(discovered.values()), True
        if retry.get("signature") == signature:
            cursor.pop("fujian_retry")
        cursor.update(recognized=True, confirmed_page=page_number, page=page_number + 1, anchors=anchors)
        if on_page:
            on_page(list(candidates.values()))
        next_page = page.locator(".el-pagination .btn-next").first
        if dates and not within(max(dates), cutoff):
            return list(discovered.values()), False
        if not await next_page.count() or not await next_page.is_visible():
            cursor["blocked"] = "无法确认分页末页"
            return list(discovered.values()), True
        if not await next_page.is_enabled() or "disabled" in (await next_page.get_attribute("class") or "").split():
            return list(discovered.values()), False
        if page_number + 1 == start + page_limit:
            break
        try:
            await advance_page(page, selector, marker, next_page, fujian=True, guard=guard)
        except PlaywrightError:
            cursor["blocked"] = "下一页加载失败，待重试"
            return list(discovered.values()), True
    return list(discovered.values()), True


async def browser_list(fetcher, channel, cutoff, page_limit, cursor, until, on_page):
    guard = getattr(fetcher, "collection_guard", None)
    from playwright.async_api import TimeoutError
    session = getattr(fetcher, "fujian_session", None)
    page, state = (await session.prepare(fetcher.channel_key, channel, fetcher.refresh_listing)
                   if session else (await fetcher.new_page(), None))
    if channel.get("fujian_table"):
        if session:
            rows, incomplete = await fujian_table_list(page, state, channel, cutoff, page_limit, cursor, until, on_page, guard)
            if incomplete and (rows or cursor.get("recognized")):
                session.reusable_channel = fetcher.channel_key
            return rows, incomplete
        channel = dict(channel, selector=".el-table__body a[href]")
    rows = {}
    try:
        selector = channel["selector"]
        if not session:
            check_collection(fetcher)
            observation.record(channel.get("id", "@unassigned"), "pagination", "browser_open")
            response = await page.goto(channel["url"], wait_until="commit", timeout=20000)
            if response and response.status >= 400:
                raise ValueError(f"HTTP {response.status} {channel['url']}")
            for action in channel.get("actions", []):
                scope = page.locator(action["scope"]) if action.get("scope") else page
                check_collection(fetcher)
                await scope.get_by_text(action["text"], exact=True).first.click(timeout=14000)
                await page.wait_for_timeout(950)
            try:
                if ready_selector := channel.get("ready_selector"):
                    await page.locator(ready_selector).first.wait_for(timeout=12000)
                await page.locator(selector).first.wait_for(timeout=12000)
            except TimeoutError as exc:
                if "请完成上方验证码" in await page.locator("body").inner_text():
                    raise ValueError("公开查询要求人工验证码，待接官方订阅或授权接口") from exc
                raise ValueError(f"公开栏目未呈现任何可读条目 ({selector})") from exc
        start = cursor.get("confirmed_page", cursor.get("page", 0))
        if state and state["empty"]:
            if start or cursor.get("anchors"):
                reset_checkpoint(cursor)
                cursor["blocked"] = "原检查点已不存在，待从首屏复核"
                return [], True
            cursor.update(recognized=True, confirmed_page=0, page=1, anchors=[])
            if on_page:
                on_page([])
            return [], False
        stable = channel.get("stable_shanghai_id", False)
        if stable and cursor.get("anchors"):
            cursor["anchors"] = [shanghai_notice_path(entry) for entry in cursor["anchors"]]
        if "confirmed_page" in cursor:
            page_limit += 1
        async with asyncio.timeout(90):
            if start:
                observation.record(channel.get("id", "@unassigned"), "pagination", "locate_checkpoint")
            located = await seek_page(page, channel, start, bool(session), guard)
        if not located:
            observation.record(channel.get("id", "@unassigned"), "pagination", "location_no_progress")
            cursor["blocked"] = "站点分页控件无法定位待补页"
            return [], True
        seen = set()
        for page_number in range(start, start + page_limit):
            verified_html = state.pop("verified_html", None) if session and page_number == 0 else None
            if not verified_html:
                if session:
                    await require_unblocked(page, selector)
                html = await page.content()
            else:
                html = verified_html
            listing, _ = list_rows(html, page.url, channel)
            rendered = BeautifulSoup(html, "html.parser").select(selector)
            dates = [date for element in rendered if (date := timestamp(list_date(element, channel)))]
            entries = [str(node.get("href") or node.get("onclick") or node.get_text(strip=True)) for node in rendered]
            if stable:
                entries = [shanghai_notice_path(entry) for entry in entries]
            signature = page_signature(entries)
            if not rendered or signature in seen:
                cursor["blocked"] = "站点分页重复返回同一页"
                return list(rows.values()), True
            if page_number == start and lost_overlap(cursor, entries):
                reset_checkpoint(cursor)
                cursor["blocked"] = "列表已变动，待从首屏重新扫描"
                return list(rows.values()), True
            seen.add(signature)
            candidates = [row for row in listing if within(row["published"], cutoff, until)]
            rows.update((row["url"], row) for row in candidates)
            cursor.update(recognized=True, confirmed_page=page_number, page=page_number + 1, anchors=entries)
            if candidates:
                cursor["target_seen"] = True
            if on_page:
                on_page(candidates)
            if rendered and len(dates) == len(rendered) and not within(max(dates), cutoff):
                return list(rows.values()), False
            if verified_html:
                current = await require_unblocked(page, selector)
                if current["loading"] or any(current[key] != state[key] for key in ("menu", "page", "rows")):
                    cursor["blocked"] = "已保存验证后的首页，待重新校验后续分页"
                    return list(rows.values()), True
            next_page = page.locator(channel["next"]).first
            if not await next_page.count() or not await next_page.is_enabled():
                terminal_selector = re.sub(r":not\([^)]*\)", "", channel["next"])
                terminal = page.locator(terminal_selector).first
                if await terminal.count():
                    return list(rows.values()), False
                cursor["blocked"] = "无法确认分页末页"
                return list(rows.values()), True
            if page_number + 1 == start + page_limit:
                break
            try:
                marker = await pagination_signature(page, selector, stable)
                numeric = await numbered_page(page, channel, page_number + 2) if channel.get("pager_links") else None
                observation.record(channel.get("id", "@unassigned"), "pagination", "browser_next")
                await advance_page(page, selector, marker, numeric or next_page, stable, bool(session), guard)
            except TimeoutError:
                cursor["blocked"] = "下一页加载超时，待重试"
                return list(rows.values()), True
        return list(rows.values()), True
    finally:
        if not session:
            await page.close()


FUJIAN_BODY = "#right-wrapper .right, .ZFCG-business-detail"
FUJIAN_NO_BODY = re.compile(r"没有查找到内容|未查找到内容|未查询到(?:相关)?内容|暂无(?:公告)?内容")
FUJIAN_EVIDENCE = r"招标条件|项目基本情况|投标文件的递交|响应文件的提交|(?:采购人|招标人|采购项目编号|采购需求|更正内容|原公告的采购项目名称)\s*[:：]\s*[^\s：:，。]{2,}"


class FujianDetailUnavailable(ValueError):
    def __init__(self, message, reason="unknown_structure"):
        super().__init__(message)
        self.reason = reason


def fujian_notice_id(url):
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.netloc != "ggzyfw.fujian.gov.cn" or parts.path.rstrip("/") != "/business/detail":
        return None
    values = parse_qs(parts.query, keep_blank_values=True)
    cid, category = values.get("cid", []), values.get("type", [])
    if len(cid) == len(category) == 1 and re.fullmatch(r"[A-Za-z0-9-]+", cid[0]) and re.fullmatch(r"[A-Z]+", category[0]):
        return category[0], cid[0]
    return None


def fujian_detail(html, row, final_url=None):
    if final_url and url_for(row["url"], final_url) != url_for(row["url"], row["url"]):
        identity = fujian_notice_id(row["url"])
        if not identity or fujian_notice_id(final_url) != identity:
            raise FujianDetailUnavailable("福建交易详情跳转后公告身份不同", "identity_mismatch")
    soup = BeautifulSoup(html, "html.parser")
    if soup.select_one("input[placeholder*='验证码']:not([type=hidden])"):
        raise FujianDetailUnavailable("福建交易详情要求人工验证码", "access_restricted")
    nodes = [(node, node.get_text(" ", strip=True)) for node in soup.select(FUJIAN_BODY)]
    valid = [(node, text) for node, text in nodes
             if len(text) >= 30 and not FUJIAN_NO_BODY.search(text) and re.search(FUJIAN_EVIDENCE, text)]
    if not valid:
        if any(FUJIAN_NO_BODY.search(text) for _, text in nodes):
            raise FujianDetailUnavailable("福建交易公开详情未提供公告正文", "body_unavailable")
        if any(node.get("aria-busy") == "true" for node, _ in nodes):
            raise FujianDetailUnavailable("福建交易详情仍在加载", "loading")
        reason = "unknown_structure" if any(len(text) >= 30 for _, text in nodes) else "portal_shell"
        raise FujianDetailUnavailable("福建交易详情未取得有效公告正文", reason)
    body, text = valid[0]
    if any(other != text and body not in node.parents for node, other in valid[1:]):
        raise FujianDetailUnavailable("福建交易出现多个不同正文容器", "unknown_structure")
    item = extract(soup, row, "福建", body=body)
    if not item.get("number"):
        detail = body.find_parent(class_="business-detail")
        header = detail.get_text(" ", strip=True) if detail else ""
        match = re.search(r"(?:招标编号|招标项目编号|采购项目编号)\s*[:：]\s*([A-Z0-9][A-Z0-9()\[\]_-]{4,})", header, re.I)
        if match and any(character.isdigit() for character in match[1]):
            item["number"] = match[1]
    return item


def same_fujian_notice(row, candidate):
    if not row.get("published") or not candidate.get("published"):
        return False
    if row["published"][:10] != candidate["published"][:10] or row.get("kind") != candidate.get("kind"):
        return False
    if norm(row.get("buyer")) and norm(candidate.get("buyer")) and norm(row["buyer"]) != norm(candidate["buyer"]):
        return False
    identity, candidate_identity = fujian_notice_id(row["url"]), fujian_notice_id(candidate["url"])
    if identity and candidate_identity and identity != candidate_identity:
        return False
    if norm(row.get("number")) and norm(candidate.get("number")):
        if norm(row["number"]) != norm(candidate["number"]):
            return False
        return True
    if identity and identity == candidate_identity:
        return norm(row["title"]) == norm(candidate["title"])
    return (norm(row.get("title")) == norm(candidate.get("title"))
            and bool(norm(row.get("buyer"))) and norm(row["buyer"]) == norm(candidate.get("buyer")))


async def recover_fujian_detail(fetcher, row, source):
    identity = fujian_notice_id(row["url"])
    legacy_evidence = norm(row.get("number")) or norm(row.get("buyer"))
    if not row.get("published") or not (identity or legacy_evidence):
        return None
    date = datetime.fromisoformat(row["published"]).replace(hour=0, minute=0, second=0, microsecond=0)
    matches = {}
    tested = {row["url"]}
    for channel in source["channels"]:
        if not effective_enabled(source, channel):
            continue
        try:
            with recovery_channel(fetcher, channel.get("id")):
                candidates, _ = await scan_list(fetcher, channel, date, page_limit=2, until=date + timedelta(days=1))
        except CollectionPaused:
            check_collection(fetcher)
            continue
        for candidate in candidates:
            url = candidate["url"]
            if url in tested or norm(candidate["title"]) != norm(row["title"]):
                continue
            if not legacy_evidence and fujian_notice_id(url) != identity:
                continue
            tested.add(url)
            html, final_url = await fetcher.page(url, True, body_ready=(FUJIAN_BODY, FUJIAN_EVIDENCE))
            try:
                item = fujian_detail(html, candidate, final_url)
            except FujianDetailUnavailable as exc:
                if exc.reason == "access_restricted":
                    raise
                continue
            if same_fujian_notice(row, item):
                matches[url] = item
    return next(iter(matches.values())) if len(matches) == 1 else None


async def detail_body(fetcher, row, source, channel):
    if source["id"] == "fj-gg":
        html, final_url = await fetcher.page(row["url"], True, body_ready=(FUJIAN_BODY, FUJIAN_EVIDENCE))
        try:
            item = fujian_detail(html, row, final_url)
            if not item["published"]:
                raise FujianDetailUnavailable("福建交易详情未识别公告发布时间")
            return item
        except FujianDetailUnavailable as exc:
            if exc.reason != "access_restricted" and row.get("_fujian_recovery", True):
                recovered = await recover_fujian_detail(fetcher, row, source)
                if recovered is not None:
                    return recovered
            raise
    if source["id"] in ("zj-cg", "sh-cg", "cn-gg"):
        html, _ = await fetcher.page(row["url"], True, article_frame=True)
    else:
        html, _ = await fetcher.page(row["url"], True) if channel.get("render_detail") else await fetcher.page(row["url"])
    try:
        item = extract(html, row, source["region"], channel.get("detail_selector"))
    except ValueError:
        if not channel.get("render"):
            raise
        item = None
    if channel.get("render") and not channel.get("render_detail") and source["id"] not in ("zj-cg", "sh-cg", "cn-gg") and (not item or not (item["number"] or item["content"] and
          ("采购人" in item["content"] or item["kind"] == "采购意向") or item["correction"])):
        html, _ = await fetcher.page(row["url"], True)
        item = extract(html, row, source["region"], channel.get("detail_selector"))
    if not item or not item["published"]:
        raise ValueError("未识别公告发布时间")
    return item


def needs_attachment_check(item):
    return bool(item.get("attachments") and (
        not item.get("deadline") or item.get("budget") is None or not item.get("buyer")))


async def check_attachments(fetcher, item, *, evidence=None):
    failures = []
    if needs_attachment_check(item):
        candidates = sorted(item["attachments"], key=lambda url: not bool(re.search("招标|采购|磋商|询价|更正", unquote(url))))
        for url in candidates[:3]:
            try:
                text = await fetcher.pdf(url)
            except CollectionPaused:
                raise
            except (httpx.TransportError, httpx.HTTPStatusError) as exc:
                retryable = (isinstance(exc, httpx.TransportError) or
                             exc.response.status_code in (408, 429) or exc.response.status_code >= 500)
                if retryable:
                    failures.append(exc)
                if evidence is not None:
                    evidence.append(dict(url=url, result="retryable_error" if retryable else "error",
                                         error=str(exc)[:220]))
                continue
            except Exception as exc:
                if evidence is not None:
                    evidence.append(dict(url=url, result="error", error=str(exc)[:220]))
                continue
            if evidence is not None:
                evidence.append(dict(url=url, result="readable" if text.strip() else "unreadable"))
            merge_attachment(item, parse_fields(text, url, origin="PDF 附件", kind=item["kind"]))
            if not item.get("buyer"):
                item["buyer"] = buyer_from(text)
                if item["buyer"]:
                    item["buyer_attachment"] = url
            if not needs_attachment_check(item):
                break
    return failures


async def detail(fetcher, row, source, channel):
    item = await detail_body(fetcher, row, source, channel)
    await check_attachments(fetcher, item)
    return item
