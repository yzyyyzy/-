import unittest
from unittest.mock import AsyncMock, patch

from collector import FujianDetailUnavailable, detail_body, fujian_detail, recover_fujian_detail


HOST = "https://ggzyfw.fujian.gov.cn/business/detail"
URL = HOST + "?type=ZFCG&cid=D01-1234-7&name=quoted"
ROW = dict(url=URL, title="消防设备采购公告", published="2026-12-03T00:00:00+08:00",
           published_precision="date", kind="招标", number="", buyer="")
SOURCE = dict(id="fj-gg", channels=[dict(id="fj-gg-purchase")])
BODY = '<div class="ZFCG-business-detail"><p>采购人：甲单位</p><p>采购项目编号：FJ-21</p><p>采购需求：消防设备采购，按公告规定提交响应文件。</p></div>'
SHELL = '<main id="right-wrapper"><div class="right">招标项目编号： 信息来源： 采购/资审公告</div></main>'


class FujianRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def test_first_matching_container_can_be_shell(self):
        self.assertEqual(fujian_detail(SHELL + BODY, ROW)["number"], "FJ-21")

    def test_failure_types_keep_empty_and_loading_unverified(self):
        for html, reason in ((SHELL, "portal_shell"),
                             ('<div class="ZFCG-business-detail" aria-busy="true"></div>', "loading"),
                             ('<div class="ZFCG-business-detail">没有查找到内容</div>', "body_unavailable"),
                             ('<input placeholder="请输入验证码">', "access_restricted")):
            with self.subTest(reason=reason), self.assertRaises(FujianDetailUnavailable) as error:
                fujian_detail(html, ROW)
            self.assertEqual(error.exception.reason, reason)

    def test_changed_redirect_identity_is_rejected(self):
        with self.assertRaises(FujianDetailUnavailable) as error:
            fujian_detail(BODY, ROW, URL.replace("D01-1234-7", "288692"))
        self.assertEqual(error.exception.reason, "identity_mismatch")

    async def test_exact_official_id_alias_can_recover_without_buyer_or_number(self):
        alias = URL.replace("&name=quoted", "")
        rows = [dict(ROW, url=URL.replace("D01-1234-7", "288692")), dict(ROW, url=alias)]
        fetcher = type("Fixture", (), {})()
        fetcher.page = AsyncMock(return_value=(BODY, alias))
        with patch("collector.scan_list", new=AsyncMock(return_value=(rows, False))):
            found = await recover_fujian_detail(fetcher, ROW, SOURCE)
        self.assertEqual(found["url"], alias)
        self.assertEqual(fetcher.page.await_count, 1)

    async def test_restricted_page_does_not_search_alternatives(self):
        fetcher = type("Fixture", (), {})()
        fetcher.page = AsyncMock(return_value=('<input placeholder="验证码">', URL))
        with patch("collector.scan_list", new=AsyncMock()) as search:
            with self.assertRaises(FujianDetailUnavailable):
                await detail_body(fetcher, ROW, SOURCE, {})
        search.assert_not_awaited()
