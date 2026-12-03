import unittest
import xml.etree.ElementTree as ET
from datetime import date
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))

from collect_rights import build_feed, parse_page, plan, trade

ROW = dict(aptNm="디에이치 퍼스티어 아이파크", umdNm="개포동", dealYear="2026",
           dealMonth="7", dealDay="16", dealAmount="373,000", excluUseAr="84.9956",
           floor="10", rightGbn="입주권", cdealType="O", cdealDay="26.09.02")


class RightsTests(unittest.TestCase):
    def test_official_record_and_cancellation(self):
        row = trade(ROW, "11680", "202607")
        self.assertEqual((row["kind"], row["price"], row["area"], row["cancelled"]),
                         ("입주권", 373000, 84.9956, True))
        with self.assertRaises(ValueError):
            trade(ROW, "11680", "202610")

    def test_coverage_prioritizes_recent_and_resumes_empty_months(self):
        covered = {("11680", "202609"), ("11680", "202610")}
        jobs = plan({"11680"}, covered, date(2026, 12, 4), 100)
        self.assertEqual(jobs[:4], [("11680", f"2026{month}") for month in ("12", "11", "10", "09")])
        self.assertEqual(len(jobs), 100)
        self.assertEqual(jobs[-1][0], "11680")
        self.assertNotIn(("11680", "200705"), jobs)

    def test_feed_preserves_identical_contracts_and_region(self):
        targets = [{"id":"target", "code":"11680", "n":"디에이치퍼스티어아이파크"}]
        parts = {("11680", "202607"): [ROW, ROW], ("41135", "202607"): [ROW]}
        payload = build_feed(targets, parts, date(2026, 12, 4))
        self.assertEqual(len(payload["targets"]["target"]), 2)
        self.assertEqual(payload["coverage"]["11680"]["completed"], 1)

    def test_api_empty_partition_and_auth_failure_are_distinct(self):
        empty = ET.fromstring("<response><header><resultCode>000</resultCode></header><body><totalCount>0</totalCount></body></response>")
        self.assertEqual(parse_page(empty), (0, []))
        denied = ET.fromstring("<OpenAPI_ServiceResponse><cmmMsgHeader><returnReasonCode>30</returnReasonCode></cmmMsgHeader></OpenAPI_ServiceResponse>")
        with self.assertRaisesRegex(RuntimeError, "30"):
            parse_page(denied)


if __name__ == "__main__":
    unittest.main()
