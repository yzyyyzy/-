import unittest

from notice_fields import merge_attachment, parse_fields


class DeadlineEvidenceTests(unittest.TestCase):
    def parse(self, text, **kwargs):
        return parse_fields(text, "https://example.invalid/notice", **kwargs)

    def test_mixed_precision_on_different_days_conflicts(self):
        item = self.parse("递交截止时间：2026-12-04 10:00\n递交截止时间：2026-12-05")
        self.assertIsNone(item["deadline"])
        proof = item["evidence"]["deadline"]
        self.assertEqual(proof["status"], "日期不一致，待核")
        self.assertIn("2026-12-04 10:00", proof["raw"])
        self.assertIn("2026-12-05", proof["raw"])

    def test_same_date_can_fill_precision_but_two_times_conflict(self):
        for other, expected in (("2026-12-04", "2026-12-04T10:00:00+08:00"),
                                ("2026-12-04 11:00", None)):
            with self.subTest(other=other):
                item = self.parse(f"递交截止时间：2026-12-04 10:00\n递交截止时间：{other}")
                self.assertEqual(item["deadline"], expected)

    def test_other_fields_and_explicit_package_date_are_separate(self):
        item = self.parse("递交截止时间：2026-12-04 10:00\n投标截止时间（合同包1）：2026-12-05 10:00\n"
                          "报名截止时间：2026-12-01\n获取采购文件截止时间：2026-12-03 11:00\n"
                          "开标时间：2026-12-06 10:00")
        self.assertEqual(item["deadline"], "2026-12-04T10:00:00+08:00")
        self.assertEqual(item["evidence"]["deadline"]["package_candidates"][0]["date"], "2026-12-05")
        self.assertEqual(item["evidence"]["registration_deadline"]["date"], "2026-12-01")
        self.assertEqual(item["document_deadline"], "2026-12-03T11:00:00+08:00")
        self.assertEqual(item["opening_at"], "2026-12-06T10:00:00+08:00")

    def test_correction_uses_explicit_revised_value(self):
        item = self.parse("递交截止时间：2026-12-04 10:00",
                          kind="更正", tables=[[["序号", "更正事项", "更正前", "更正后"],
                                              ["1", "递交截止时间", "2026-12-04 10:00", "2026-12-05"]]])
        self.assertIsNone(item["deadline"])
        self.assertEqual(item["evidence"]["deadline"]["date"], "2026-12-05")

    def test_attachment_conflict_keeps_both_sources(self):
        item = self.parse("递交截止时间：2026-12-04 10:00")
        attachment = parse_fields("递交截止时间：2026-12-05", "https://example.invalid/file.pdf",
                                  origin="PDF 附件")
        merge_attachment(item, attachment)
        merge_attachment(item, attachment)
        self.assertIsNone(item["deadline"])
        proof = item["evidence"]["deadline"]
        self.assertEqual(proof["status"], "日期不一致，待核")
        self.assertEqual([source["url"] for source in proof["sources"]],
                         ["https://example.invalid/notice", "https://example.invalid/file.pdf"])

    def test_attachment_same_day_supplies_time(self):
        item = self.parse("递交截止时间：2026-12-04")
        attachment = self.parse("递交截止时间：2026-12-04 10:00", origin="PDF 附件")
        merge_attachment(item, attachment)
        self.assertEqual(item["deadline"], "2026-12-04T10:00:00+08:00")
