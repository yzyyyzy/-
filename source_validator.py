"""Offline validation and runtime access for the source configuration."""

import argparse
import ipaddress
import json
import re
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlsplit

import soupsieve

ROOT = Path(__file__).resolve().parent
SOURCE_FILE = ROOT / "sources.json"
ID = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*", re.ASCII)
ADAPTER_FIELDS = {
    "zj-procurement": ("code",),
    "sh-procurement": ("code",),
    "zj-trade": ("code",),
    "xm-purchase": ("data_type", "kind"),
}
DATED_PROCUREMENT = frozenset(("zj-procurement", "sh-procurement"))
SHARED_CHANNEL_ADAPTERS = {
    "zj-cg-notice": "zj-procurement",
    "zj-cg-intention": "zj-procurement",
    "sh-cg-notice": "sh-procurement",
    "sh-cg-intention": "sh-procurement",
}
FUJIAN_VERIFICATION_HOST = "zfcg.czt.fujian.gov.cn"


class ConfigurationError(ValueError):
    pass


class CollectionPaused(Exception):
    pass


def list_interval_minutes(source):
    return 15 if source.get("supplement") else 5


def effective_enabled(source, channel):
    return source.get("enabled", True) and channel.get("enabled", True)


def iter_channels(sources):
    for source in sources:
        for channel in source["channels"]:
            yield channel["id"], source, channel


def hostname(value):
    if not isinstance(value, str) or not value or not value.isascii():
        return False
    try:
        ipaddress.ip_address(value)
        return True
    except ValueError:
        return len(value) <= 253 and all(
            re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", label)
            for label in value.split(".")
        )


def entry_host(value):
    if not isinstance(value, str) or re.search(r"[\s\x00-\x1f\x7f\\]", value):
        return None
    try:
        url = urlsplit(value)
        port = url.port
        if (url.scheme not in ("http", "https") or url.username is not None or url.password is not None
                or port == 0 or url.netloc.endswith(":") or not hostname(url.hostname)):
            return None
        return url.hostname.lower()
    except ValueError:
        return None


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def selector_valid(value, playwright):
    if not nonempty(value):
        return False
    # Configured Playwright CSS extends standard CSS with :visible.
    if playwright:
        value = re.sub(r""":(?:has-text|text-is|text)\((?:"[^"]*"|'[^']*')\)""", ":is(*)", value)
    candidate = re.sub(r":visible\b", ":is(*)", value) if playwright else value
    try:
        soupsieve.compile(candidate)
    except (ValueError, NotImplementedError, soupsieve.SelectorSyntaxError):
        return False
    return True


def validate(sources):
    errors, warnings = [], []
    if not isinstance(sources, list) or not sources:
        return ["sources: 必须是非空数组"], warnings
    groups, channels = set(), set()

    def check_id(value, seen, path):
        if not isinstance(value, str) or not ID.fullmatch(value):
            errors.append(f"{path}: 缺少 ID 或格式非法")
        elif value in seen:
            errors.append(f"{path}: 重复 ID {value}")
        else:
            seen.add(value)

    def booleans(entry, fields, path):
        for field in fields:
            if field in entry and not isinstance(entry[field], bool):
                errors.append(f"{path}.{field}: 必须是布尔值")

    for si, source in enumerate(sources):
        if not isinstance(source, dict):
            errors.append(f"sources[{si}]: 必须是对象")
            continue
        path = f"sources[{si}] ({source.get('id', '?')})"
        check_id(source.get("id"), groups, f"{path}.id")
        for field in ("name", "region"):
            if not isinstance(source.get(field), str) or (field == "name" and not nonempty(source[field])):
                errors.append(f"{path}.{field}: 缺少非空文本")
        booleans(source, ("enabled", "supplement", "manual_verification"), path)
        hosts = source.get("allowed_hosts")
        if not isinstance(hosts, list) or not hosts or not all(hostname(h) for h in hosts):
            errors.append(f"{path}.allowed_hosts: 必须列出明确、有效的主机名")
            hosts = []
        configured = source.get("channels")
        if not isinstance(configured, list):
            errors.append(f"{path}.channels: 必须是数组")
            continue
        for ci, channel in enumerate(configured):
            cp = f"{path}.channels[{ci}]"
            if not isinstance(channel, dict):
                errors.append(f"{cp}: 必须是对象")
                continue
            cp += f" ({channel.get('id', '?')})"
            check_id(channel.get("id"), channels, f"{cp}.id")
            if not nonempty(channel.get("name")):
                errors.append(f"{cp}.name: 缺少非空文本")
            host = entry_host(channel.get("url"))
            if not host:
                errors.append(f"{cp}.url: 必须是无凭据的合法 HTTP(S) 绝对地址")
            elif host not in {h.lower() for h in hosts}:
                errors.append(f"{cp}.url: 主机 {host} 未在 allowed_hosts 中")
            booleans(channel, ("enabled", "browser_list", "render", "render_detail", "discover",
                               "national", "ccgp", "fujian_table", "stable_shanghai_id"), cp)
            browser = channel.get("browser_list") is True
            adapter = channel.get("adapter")
            key = channel.get("id")
            expected_adapter = SHARED_CHANNEL_ADAPTERS.get(key) if isinstance(key, str) else None
            if expected_adapter and (browser or adapter != expected_adapter):
                errors.append(f"{cp}.adapter: 共享分页栏目需要 {expected_adapter}")
            if "adapter" in channel:
                if not isinstance(adapter, str) or adapter not in ADAPTER_FIELDS:
                    errors.append(f"{cp}.adapter: 未注册适配器 {adapter!r}")
                else:
                    for field in ADAPTER_FIELDS[adapter]:
                        if not nonempty(channel.get(field)):
                            errors.append(f"{cp}.{field}: {adapter} 缺少必需配置")
                    if browser:
                        errors.append(f"{cp}: browser_list 与 adapter 不能同时使用")
                    if channel.get("selector"):
                        warnings.append(f"{cp}.selector: 结构化列表会忽略此选择器")
            if browser:
                for field in ("selector", "next"):
                    if not nonempty(channel.get(field)):
                        errors.append(f"{cp}.{field}: 浏览器列表或分页缺少选择器")
            for field in ("selector", "next", "ready_selector", "pager_links", "jump_selector",
                          "title_selector", "published_selector", "number_selector", "detail_selector"):
                if field in channel and not selector_valid(
                        channel[field], browser and field in ("next", "ready_selector", "pager_links", "jump_selector", "selector")):
                    errors.append(f"{cp}.{field}: 选择器语法非法")
            for field in ("kind", "row_class"):
                if field in channel and not nonempty(channel[field]):
                    errors.append(f"{cp}.{field}: 必须是非空文本")
            if "min_title" in channel and (type(channel["min_title"]) is not int or channel["min_title"] < 1):
                errors.append(f"{cp}.min_title: 必须是正整数")
            if "kind_by_path" in channel and (not isinstance(channel["kind_by_path"], dict) or
                    any(not k.startswith("/") or not nonempty(v) for k, v in channel["kind_by_path"].items())):
                errors.append(f"{cp}.kind_by_path: 必须将绝对路径前缀映射到公告类型")
            actions = channel.get("actions", [])
            if not isinstance(actions, list):
                errors.append(f"{cp}.actions: 必须是数组")
                actions = []
            for ai, action in enumerate(actions):
                if (not isinstance(action, dict) or not nonempty(action.get("text")) or
                        ("scope" in action and not selector_valid(action["scope"], True))):
                    errors.append(f"{cp}.actions[{ai}]: 需要有效的 text 和可选 scope")
            if channel.get("fujian_table") and (
                    source.get("id") != "fj-cg" or not browser or not actions or
                    not isinstance(actions[0], dict) or not nonempty(actions[0].get("scope")) or
                    not nonempty(channel.get("kind"))):
                errors.append(f"{cp}.fujian_table: 需要福建省站浏览器配置、kind 和首个菜单 scope/text")
            if source.get("manual_verification") and (source.get("id") != "fj-cg" or
                    host != FUJIAN_VERIFICATION_HOST or not channel.get("url", "").startswith("https://") or
                    not browser or not actions or not isinstance(actions[0], dict) or
                    not nonempty(actions[0].get("scope"))):
                errors.append(f"{cp}: 人工验证需要福建省站浏览器配置和菜单 scope/text")
    return errors, warnings


@lru_cache(maxsize=4)
def parse_config(raw):
    try:
        sources = json.loads(raw.decode("utf-8-sig"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ConfigurationError(f"sources.json: {exc}") from exc
    errors, warnings = validate(sources)
    if errors:
        raise ConfigurationError("\n".join(
            [*(f"ERROR {error}" for error in errors), *(f"WARNING {warning}" for warning in warnings)]))
    return sources, warnings


def read_sources(path=None):
    try:
        raw = (path or SOURCE_FILE).read_bytes()
    except OSError as exc:
        raise ConfigurationError(f"无法读取来源配置: {exc}") from exc
    return parse_config(raw)[0]


def collection_guard(key):
    def check():
        try:
            sources = read_sources()
        except ConfigurationError as exc:
            raise CollectionPaused(str(exc)) from exc
        if not any(cid == key and effective_enabled(source, channel)
                   for cid, source, channel in iter_channels(sources)):
            raise CollectionPaused(f"栏目 {key} 已暂停")
    return check


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=SOURCE_FILE)
    args = parser.parse_args()
    try:
        sources = read_sources(args.config)
    except ConfigurationError as exc:
        parser.exit(1, f"{exc}\n来源配置校验失败，后台采集不会启动。\n")
    _, warnings = validate(sources)
    for warning in warnings:
        print(f"WARNING {warning}")
    rows = list(iter_channels(sources))
    for key, source, channel in rows:
        print(f"OK {source['id']} / {key} {'启用' if effective_enabled(source, channel) else '停用'}")
    print(f"校验通过：{len(sources)} 个来源，{len(rows)} 个栏目，"
          f"{sum(effective_enabled(s, c) for _, s, c in rows)} 个有效启用。")


if __name__ == "__main__":
    main()
