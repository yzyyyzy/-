import base64
import json
import unittest

from storage import shanghai_soe_notice_url


class ShanghaiSoeIdentityTests(unittest.TestCase):
    def test_only_observed_navigation_context_is_an_alias(self):
        route = "https://ljsca.shggzy.com/gqcgzbgg/9196222"

        def segment(value):
            return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

        header = segment({"alg": "HS256"})
        context = segment({"path": "/search/queryContents.jhtml", "pageNo": 1, "exp": 1798054057997})
        token = f"{header}.{context}." + "x" * 43
        for url in (route, f"{route}?cExt={token}", f"{route}?cExt={token}&isIndex=",
                    f"{route}?isIndex=&cExt={token}"):
            with self.subTest(url=url):
                self.assertEqual(shanghai_soe_notice_url(url), route)

        for url in (f"{route}?cExt={token}&unknown=1", f"{route}?cExt={token}&cExt={token}",
                    f"{route}?cExt={token}&isIndex=1", f"{route}?cExt=unverified",
                    f"{route}?cExt={token}#anchor", route.replace("gqcgzbgg", "gqcgbggg"),
                    route.replace("https:", "http:"), route.replace("ljsca.shggzy.com", "example.test")):
            with self.subTest(url=url):
                self.assertIsNone(shanghai_soe_notice_url(url))
