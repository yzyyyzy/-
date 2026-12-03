"""Parse procurement amounts and times with the original evidence."""
import re
import unicodedata
from datetime import datetime
from decimal import Decimal

from storage import TZ, stamp

DATE = (r"20\d{2}\s*[年./-]\s*\d{1,2}\s*[月./-]\s*\d{1,2}(?:\s*日)?"
        r"(?:(?:[ T　]+(?:(?:上午|下午|晚上)\s*)?|(?:上午|下午|晚上)\s*)\d{1,2}\s*[:：时点]\s*\d{2}"
        r"(?:\s*[:：]\s*\d{2}|分)?)?")
UNITS = {"亿元": 100_000_000, "千万元": 10_000_000, "百万元": 1_000_000,
         "万元": 10_000, "千元": 1000, "百元": 100, "元": 1}
UNIT_PATTERN = "|".join(UNITS)
AMOUNT = rf"(?:人民币\s*)?[¥￥]?\s*(?P<amount>\d{{1,3}}(?:,\d{{3}})+(?:\.\d+)?|\d+(?:\.\d+)?)\s*(?P<unit>{UNIT_PATTERN})?"
UNIT = rf"(?:\s*\(\s*(?P<label_unit>{UNIT_PATTERN})\s*\))?"
PROJECT_BUDGET = r"(?:采购预算(?:金额)?|项目(?:采购)?预算(?:金额)?|总预算(?:金额)?|预算(?:金额|总额|价)?(?=\s*[(：:]|\s+\d))"
MAXIMUM = r"(?:最高(?:投标|响应|报价)?限价|最高投标报价)"
LIMIT = rf"(?:{MAXIMUM}|招标控制价|本项目控制价)"
PACKAGE = r"(?:合同包|采购包|分包|标包|包号|标项|第)\s*(?:号\s*)?(?P<package>[A-Z]?\d{1,3}|[一二三四五六七八九十]+|[A-Z])(?:包|号)?"
SUBMISSION = (
    r"(?:提交|递交)\s*(?:首次)?(?:投标|响应|报价)\s*文件(?:的)?\s*截止(?:时间|日期)?"
    r"|(?:投标|响应|报价)\s*文件(?:的)?\s*(?:提交|递交)(?:的)?\s*截止(?:时间|日期)?"
    r"|(?:投标|响应|报价)\s*(?:文件)?\s*截止(?:时间|日期)?"
    r"|(?m:^[ \t]*(?:\d+\s*[、.．]\s*)?递交截止(?:时间|日期))"
)
SUBMISSION_SECTION = (
    r"(?:投标|响应|报价)\s*文件\s*(?:的)?(?:提交|递交)"
    r"|提交投标文件截止时间、开标时间和地点"
)
DATE_LABELS = {
    "deadline": SUBMISSION,
    "registration_deadline": r"(?:报名|登记|投标登记)\s*截止(?:时间|日期)?",
    "document_deadline": r"(?:获取|下载|购买|领取|售卖)(?:招标|采购|磋商|询价|招投标)?(?:文件|标书)(?:的)?\s*截止(?:时间|日期)?|标书售卖截止(?:时间|日期)?",
    "opening_at": r"(?:开标时间|开启(?:响应文件)?时间|响应文件开启时间)",
}
FIELD_SCHEMA = tuple(DATE_LABELS) + ("budget", "ceiling", "package_budgets")


def clean(text):
    return unicodedata.normalize("NFKC", text or "").replace("\u00a0", " ")


def date_value(raw):
    numbers = [int(n) for n in re.findall(r"\d+", raw)]
    if len(numbers) >= 5 and re.search("下午|晚上", raw) and numbers[3] < 12:
        numbers[3] += 12
    try:
        date = datetime(*numbers, tzinfo=TZ)
    except ValueError:
        return None, None
    return (stamp(date), date.date().isoformat()) if len(numbers) >= 5 else (None, date.date().isoformat())


def text_from(node):
    """Separate HTML table columns and block boundaries without splitting inline phrases."""
    for child in node.select("script,style,nav,footer,noscript"):
        child.decompose()
    for child in node.select("br"):
        child.replace_with("\n")
    for child in node.select("p,div,li,tr,h1,h2,h3,section"):
        child.insert_before("\n")
    for child in node.select("td,th"):
        child.insert_after(" | ")
    return "\n".join(" ".join(line.split()) for line in node.get_text().splitlines() if line.strip())


def evidence(url, origin, raw, status="已提取", date=None):
    result = dict(url=url, origin=origin, raw=" ".join(raw.split()), status=status)
    if date:
        result["date"] = date
    return result


def amount_value(match):
    value = Decimal(match["amount"].replace(",", ""))
    unit = match["unit"] or match["label_unit"] or "元"
    return float(value * UNITS[unit])


def money_matches(text, label):
    pattern = rf"(?:{label})(?:或其计算方法|\((?:即|同)[^)\n]{{1,40}}\))?{UNIT}\s*[:=|]?\s*(?:为\s*)?{AMOUNT}"
    for match in re.finditer(pattern, text):
        if re.match(r"\s*(?:%|日|月(?!元)|年|[-—~～至]\s*\d)", text[match.end():]):
            continue
        yield match


def package_before(text, start):
    line_start = text.rfind("\n", 0, start) + 1
    prefix = text[line_start:start].strip()
    match = re.search(PACKAGE + r"(?:[^。；;]{0,30})$", prefix)
    if match:
        return match["package"]
    for line in reversed(text[max(0, line_start - 600):line_start].splitlines()):
        if re.match(r"^[一二三四五六七八九十]+[、.]|^项目(?:名称|基本情况)|^合同履行", line):
            break
        if match := re.fullmatch(PACKAGE + r"\s*[:|]?", line):
            return match["package"]
    return ""


def find_money(text, url, origin):
    total, ceilings, packages = [], [], {}
    explicit_limits = list(money_matches(text, MAXIMUM))
    for field, matches in (("budget", money_matches(text, PROJECT_BUDGET)),
                           ("ceiling", explicit_limits or money_matches(text, LIMIT))):
        for match in matches:
            package = package_before(text, match.start())
            value = amount_value(match)
            proof = evidence(url, origin, match[0])
            if package:
                key = "amount" if field == "budget" else "ceiling"
                entry = packages.setdefault(package, dict(package=package))
                if key in entry and entry[key] != value:
                    entry[key] = None
                else:
                    entry[key] = value
                entry[f"{key}_evidence"] = proof
            elif field == "budget":
                total.append((value, proof))
            else:
                ceilings.append((value, proof))
    for line in text.splitlines():
        if not re.match(rf"\s*(?:{LIMIT})\s*(?:\([^)]*\))?\s*[:：]", line):
            continue
        limit_unit = re.search(rf"\(({UNIT_PATTERN})\)", line)
        for match in re.finditer(rf"{PACKAGE}\s*[:：]\s*{AMOUNT}", line):
            unit = match["unit"] or (limit_unit[1] if limit_unit else "元")
            value = float(Decimal(match["amount"].replace(",", "")) * UNITS[unit])
            entry = packages.setdefault(match["package"], dict(package=match["package"]))
            entry.update(ceiling=value, ceiling_evidence=evidence(url, origin, match[0]))
    return total, ceilings, packages


def missing_budget_evidence(text, url, origin):
    undisclosed = r"(?:未披露|未公开|不公开|未公布|不公布|未对外公开)(?:具体金额)?"
    explicit = rf"(?:项目预算(?:金额)?|采购预算(?:金额)?|预算金额|总预算)[ \t]*(?:[:=|][ \t]*)?{undisclosed}"
    candidates = []
    for match in re.finditer(rf"{PROJECT_BUDGET}{UNIT}[ \t]*[:=|][ \t]*[^\n。；;]{{1,140}}|{explicit}", text):
        if package_before(text, match.start()):
            continue
        raw = match[0]
        status = ("原文明确未披露" if re.fullmatch(explicit, raw)
                  or re.search(rf"[:=|]\s*{undisclosed}\s*[,.，。]?$", raw)
            else "已识别预算表述，未能提取金额")
        candidates.append(dict(evidence(url, origin, raw, status), amount_missing=True))
    return next((item for item in candidates if item["status"] == "原文明确未披露"),
                candidates[0] if candidates else None)


def table_amounts(tables, url):
    packages = {}
    for rows in tables:
        for i, header in enumerate(rows[:5]):
            package_index = next((j for j, cell in enumerate(header) if re.search(r"包号|标项号|标段号|合同包|采购包|标项", cell)), None)
            if package_index is None:
                continue
            budget_columns = [(j, "ceiling" if re.search(LIMIT, cell) else "amount", cell)
                              for j, cell in enumerate(header) if re.search(PROJECT_BUDGET + "|" + LIMIT, cell)]
            if not budget_columns:
                continue
            for row in rows[i + 1:]:
                if package_index >= len(row):
                    continue
                token = clean(row[package_index]).strip()
                package = re.search(PACKAGE, token)
                key = package["package"] if package else token if re.fullmatch(r"\d{1,3}|[A-Z]", token) else ""
                if not key:
                    continue
                item = packages.setdefault(key, dict(package=key))
                for column, field, label in budget_columns:
                    if column >= len(row):
                        continue
                    unit = re.search(rf"\((?:{UNIT_PATTERN})\)", clean(label))
                    value = "预算金额" + (unit[0] if unit else "") + ":" + clean(row[column])
                    match = next(money_matches(value, "预算金额"), None)
                    if match:
                        item[field] = amount_value(match)
                        item[f"{field}_evidence"] = evidence(url, "公告表格", f"{token} · {label}：{row[column]}")
            break
    return packages


def dates_from(text, label, correction, field):
    separator = r"[\s:：|为于，,。()]*"
    joined = rf"(?P<label>{label})(?:[ \t]*\((?P<qualifier>[^)\n]{{1,100}})\))?{separator}(?P<date>{DATE})"
    candidates = list(re.finditer(joined, text))
    if field == "deadline":
        candidates += list(re.finditer(
            rf"(?P<label>{SUBMISSION_SECTION})[\s:|、,，]*(?:截止)?时间{separator}(?P<date>{DATE})", text))
    accepted = []
    for match in candidates:
        prior = text[text.rfind("\n", 0, match.start()) + 1:match.start()]
        tail = text[match.end():match.end() + 120].split("\n")[0]
        qualifier = match.groupdict().get("qualifier") or ""
        scope = re.search(PACKAGE, qualifier) or re.fullmatch(rf"\s*{PACKAGE}[ \t:：|、的]*", prior)
        package = scope[0].strip() if scope else ""
        if correction:
            changed = re.search(r"(?:现(?:延期|调整|变更|更正)?|更正后(?:内容)?|调整后|变更后|延期后|改为|延期至|更正为|变更为|调整为)\s*(?:为|至|到|[:：|])?\s*(" + DATE + ")", tail)
            if changed:
                accepted.append((changed[1], match["label"] + " · " + changed[0], package))
                continue
            if prior.rstrip().endswith("原") or re.search(r"原(?:公告|定|截止|时间|为|[:：])|更正前|变更前", prior):
                continue
        raw = match["date"]
        accepted.append((raw, match["label"] + "：" + raw, package))
    return accepted


CORRECTION_FIELDS = rf"(?:{PROJECT_BUDGET}|{LIMIT}|{SUBMISSION_SECTION}|{'|'.join(DATE_LABELS.values())})"
CORRECTION_FIELD_LINE = re.compile(
    rf"^[ \t]*(?:(?:\d+|[一二三四五六七八九十]+)[、.)]\s*)?"
    rf"(?:原(?:公告的)?|新|更正后[:：]?)?\s*(?:{PACKAGE}\s*[:：、]?\s*)?"
    rf"{CORRECTION_FIELDS}(?=\s*[:：(]|\s*\d|\s*$)")
CORRECTION_PACKAGE_HEADING = re.compile(rf"\s*{PACKAGE}\s*[:|]?")


def correction_field_lines(text):
    return "\n".join(line for line in text.splitlines()
                     if CORRECTION_FIELD_LINE.match(line) or CORRECTION_PACKAGE_HEADING.fullmatch(line))


def correction_rows(rows):
    qualified = []
    for label, value in rows:
        line = clean(f"{label.strip()}：{value.strip()}")
        if CORRECTION_FIELD_LINE.match(line):
            qualified.append(line)
    return "\n".join(qualified)


def correction_text(text, tables):
    """Prefer expressly transcribed after-values over original values."""
    for grid in tables:
        for index, header in enumerate(grid[:5]):
            after = next((i for i, cell in enumerate(header) if "更正后" in cell or "变更后" in cell), None)
            if after is not None and after >= 2:
                rows = [(row[after-2], row[after]) for row in grid[index+1:] if len(row) > after]
                if rows:
                    return correction_rows(rows)
    old_new = re.compile(r"更正前内容\s*[|:]\s*更正后内容[^\n]*(?:\n|$)")
    header = old_new.search(text)
    if header:
        rows = []
        for line in text[header.end():].splitlines():
            if " | " not in line:
                break
            cells = [cell.strip() for cell in line.strip(" |").split(" | ")]
            if len(cells) >= 4:
                rows.append((cells[-3], cells[-1]))
        if rows:
            return correction_rows(rows)
    sections = re.findall(r"(?:^|\n)[ \t]*(?:现修改为|现调整为|现变更为|现更正为)[：:][ \t]*\n?"
                          r"(.+?)(?=\n(?:\d+[、.]|[一二三四五六七八九十]+[、.])|\Z)", text, re.S)
    return "\n".join(sections) if sections else text


def parse_fields(text, url, *, origin="公告正文", kind="", tables=()):
    text = clean(text)
    correction = kind == "更正"
    revised = correction_text(text, tables) if correction else text
    field_lines = correction_field_lines(revised) if correction else revised
    money_text = field_lines
    if correction and revised == text:
        money_text = "\n".join(line for line in field_lines.splitlines()
                               if not re.search(r"更正前|原(?:公告的)?(?:采购)?预算|原(?:公告的)?最高限价", line))
    total, ceilings, packages = find_money(money_text, url, origin)
    if tables and not correction:
        for package, amounts in table_amounts(tables, url).items():
            packages.setdefault(package, {}).update(amounts)
    result = dict.fromkeys(FIELD_SCHEMA)
    result["evidence"] = {}
    for key, candidates in (("budget", total), ("ceiling", ceilings)):
        distinct = {number for number, _ in candidates}
        if len(distinct) == 1:
            result[key], result["evidence"][key] = candidates[0]
        elif candidates:
            result["evidence"][key] = evidence(url, origin, " / ".join(p["raw"] for _, p in candidates[:4]), "金额不一致，待核")
    if "budget" not in result["evidence"]:
        if proof := missing_budget_evidence(money_text, url, origin):
            result["evidence"]["budget"] = proof
    result["package_budgets"] = list(packages.values())
    for key, label in DATE_LABELS.items():
        if key == "deadline" and kind in ("采购意向", "终止"):
            continue
        candidates = dates_from(field_lines if key == "deadline" else revised, label, correction, key)
        if correction and revised != text and not candidates:
            fallback = correction_field_lines(text) if key == "deadline" else text
            candidates = dates_from(fallback, label, True, key)
        dates = []
        package_candidates = []
        for date, raw, package in candidates:
            timed, day = date_value(date)
            if day and package:
                package_candidates.append(dict(package=package, date=day, time=timed, raw=raw))
            elif day:
                dates.append((timed, day, raw))
        if dates:
            if len({timed for timed, _, _ in dates if timed}) > 1 or len({day for _, day, _ in dates}) > 1:
                result["evidence"][key] = evidence(url, origin, " / ".join(raw for _, _, raw in dates[:4]),
                                                   "日期不一致，待核")
            else:
                timed, day, raw = next((entry for entry in dates if entry[0]), dates[0])
                result[key] = timed
                result["evidence"][key] = evidence(url, origin, raw, "已提取" if timed else "仅日期", day)
        if package_candidates:
            proof = result["evidence"].setdefault(
                key, evidence(url, origin, " / ".join(row["raw"] for row in package_candidates[:4]),
                              "仅分包日期，待核"))
            proof["package_candidates"] = package_candidates
    return result


def merge_attachment(item, fields, *, compare_dates=True):
    for key in FIELD_SCHEMA:
        proof = item["evidence"].get(key)
        attachment_proof = fields["evidence"].get(key)
        if compare_dates and key in DATE_LABELS and proof and attachment_proof:
            body_day, attachment_day = proof.get("date"), attachment_proof.get("date")
            body_time, attachment_time = item.get(key), fields.get(key)
            conflicting = (body_day and attachment_day and
                           (body_day != attachment_day or body_time and attachment_time and body_time != attachment_time))
            if conflicting or "不一致" in proof["status"] or "不一致" in attachment_proof["status"]:
                sources = list(proof.get("sources", [proof]))
                for source in attachment_proof.get("sources", [attachment_proof]):
                    if source not in sources:
                        sources.append(source)
                result = evidence(proof["url"], proof["origin"],
                                  " / ".join(source["raw"] for source in sources), "日期不一致，待核")
                item[key] = None
                item["evidence"][key] = dict(result, sources=sources)
                continue
        if item.get(key) in (None, "", []) and fields.get(key) not in (None, "", []) and not (proof and "不一致" in proof["status"]):
            if proof and proof.get("date") and attachment_proof and proof["date"] != attachment_proof.get("date"):
                continue
            item[key] = fields[key]
            if attachment_proof:
                if proof and proof.get("package_candidates"):
                    attachment_proof = dict(attachment_proof, package_candidates=proof["package_candidates"])
                item["evidence"][key] = attachment_proof
        elif not proof and attachment_proof:
            item["evidence"][key] = attachment_proof
