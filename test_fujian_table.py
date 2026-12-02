import asyncio
import os
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

from playwright.async_api import Error as PlaywrightError, async_playwright

import fujian_session
import storage
from collector import Fetcher, read_sources, scan_list


LIST_HTML = """<!doctype html><meta charset="utf-8">
<ul><li class="el-menu-item is-active">采购公告</li></ul>
<form class="formState"><input id="verifycode">
<button type="button" onclick="render(1)">查询</button></form>
<div class="el-table">
 <div class="el-table__header-wrapper"><table><thead><tr>
  <th>区划</th><th>采购单位</th><th>公告标题</th><th>发布时间</th>
 </tr></thead></table></div>
 <table class="el-table__body"><tbody></tbody></table>
 <div class="el-table__empty-text"><div class="dealCodeInfo">请完成上方验证码操作</div></div>
</div>
<div class="el-pagination" hidden>
 <ul class="el-pager"><li onclick="render(1)">1</li><li onclick="render(2)">2</li></ul>
 <button class="btn-next" onclick="next()">下一页</button>
</div>
<script>
let mode = 'normal';
const opened = {};
function render(n) {
 document.querySelector('.el-table__empty-text').hidden = true;
 document.querySelector('.el-pagination').hidden = false;
 document.querySelectorAll('.el-pager li').forEach(el => el.classList.toggle('active', Number(el.innerText) === n));
 document.querySelector('.btn-next').disabled = n === 2;
 const ids = n === 1 ? ['first'] : ['second', 'third'];
 document.querySelector('tbody').innerHTML = ids.map(id => `
   <tr class="el-table__row" onclick="openNotice('${id}')">
   <td>福建省本级</td><td>某消防救援站</td><td>消防应急设备采购公告 ${id}</td><td>FIXTURE_DATE</td></tr>`).join('');
}
function openNotice(id) {
 opened[id] = (opened[id] || 0) + 1;
 if (mode !== 'partial' || id !== 'third')
   window.open('/maincms-web/articleDetail?id=' + id, '_blank', 'noopener');
}
function next() {
 if (mode === 'challenge') {
   document.querySelector('.el-table__empty-text').hidden = false;
   return;
 }
 render(2);
}
</script>"""


class FujianTableBrowserTests(unittest.TestCase):
    def test_manual_verification_and_row_click_pagination(self):
        source = next(source for source in read_sources() if source["id"] == "fj-cg")
        key, channel = "fj-cg:0", source["channels"][0]
        now = storage.now()
        html = LIST_HTML.replace("FIXTURE_DATE", now.date().isoformat())

        async def run():
            async with async_playwright() as playwright:
                try:
                    browser = await playwright.chromium.launch()
                except PlaywrightError as exc:
                    if "Executable doesn't exist" in str(exc):
                        self.skipTest("Playwright Chromium is unavailable")
                    raise
                context = await browser.new_context()
                try:
                    await context.route("**/*", lambda route: route.fulfill(
                        content_type="text/html; charset=utf-8",
                        body=html if route.request.url == channel["url"] else "<article>公告详情</article>"))
                    page = await context.new_page()
                    await page.goto(channel["url"])
                    session = fujian_session.FujianSession({key: channel})
                    session.context, session.page = context, page
                    with storage.connection() as db:
                        session.challenged(db, key)
                    async with Fetcher(session, key) as fetcher:
                        await session.observe()
                        with storage.connection() as db:
                            self.assertIsNotNone(fujian_session.active_verification(db))
                        await page.get_by_role("button", name="查询").click()
                        self.assertEqual(await page.locator("a[href]").count(), 0)
                        self.assertTrue(await page.locator("#verifycode").is_visible())
                        await session.observe()
                        with storage.connection() as db:
                            self.assertIsNone(fujian_session.active_verification(db))
                        cursor = dict(confirmed_page=5, anchors=["old anchor"])
                        await page.evaluate("mode = 'partial'")
                        rows, incomplete = await scan_list(fetcher, channel, now - timedelta(hours=1),
                                                          page_limit=2, cursor=cursor)
                        self.assertTrue(incomplete)
                        self.assertEqual(cursor["confirmed_page"], 0)
                        self.assertEqual([row["url"].split("=")[-1] for row in rows], ["first", "second"])
                        self.assertEqual(len(cursor["fujian_retry"]["urls"]), 1)
                        self.assertTrue(all(row["published_precision"] == "date" for row in rows))
                        self.assertEqual(context.pages, [page])

                    fetcher = Fetcher(session, key, refresh_listing=False)
                    async with fetcher:
                        await page.evaluate("mode = 'challenge'")
                        with self.assertRaises(fujian_session.FujianCaptchaRequired):
                            await scan_list(fetcher, channel, now - timedelta(hours=1), page_limit=2, cursor=cursor)
                        self.assertEqual(cursor["confirmed_page"], 0)
                        await page.evaluate("mode = 'normal'; render(1)")
                        rows, incomplete = await scan_list(fetcher, channel, now - timedelta(hours=1),
                                                          page_limit=2, cursor=cursor)
                        self.assertFalse(incomplete)
                        self.assertEqual(cursor["confirmed_page"], 1)
                        self.assertEqual(len(rows), 3)
                        self.assertEqual(await page.evaluate("opened.second"), 1)
                        self.assertNotIn("fujian_retry", cursor)
                        self.assertEqual(context.pages, [page])

                        await page.evaluate("""document.querySelector('tbody').innerHTML = '';
                           document.querySelector('.el-pagination').hidden = true;
                           const empty = document.querySelector('.el-table__empty-text');
                           empty.hidden = false; empty.innerText = '暂无数据';""")
                        rows, incomplete = await scan_list(fetcher, channel, now - timedelta(hours=1), cursor={})
                        self.assertEqual(rows, [])
                        self.assertFalse(incomplete)
                finally:
                    await browser.close()

        with tempfile.TemporaryDirectory() as temp, patch.object(storage, "DB", Path(temp) / "test.db"):
            storage.initialize()
            env = {"PLAYWRIGHT_BROWSERS_PATH": str(storage.ROOT / ".browser")} if (
                (storage.ROOT / ".browser").is_dir()) else {}
            with patch.dict(os.environ, env):
                asyncio.run(run())
