import unittest
from unittest.mock import patch
from http.client import RemoteDisconnected, IncompleteRead
import xml.etree.ElementTree as ET
from datetime import date
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))

from collect_rights import Collector, build_feed, parse_page, plan, trade

ROW = dict(aptNm="디에이치 퍼스티어 아이파크", umdNm="개포동", dealYear="2026",
           dealMonth="7", dealDay="16", dealAmount="373,000", excluUseAr="84.9956",
           floor="10", rightGbn="입주권", cdealType="O", cdealDay="26.09.02")


class RightsTests(unittest.TestCase):
    @patch("collect_rights.sleep")
    @patch("collect_rights.urlopen")
    def test_transient_disconnect_retries(self, urlopen, sleep):
        response = urlopen.return_value.__enter__.return_value
        response.read.return_value = b"<response><header><resultCode>000</resultCode></header><body><totalCount>0</totalCount></body></response>"
        urlopen.side_effect = [RemoteDisconnected("closed"), IncompleteRead(b""), urlopen.return_value]
        self.assertEqual(Collector("test").page("11680", "202612", 1), (0, []))
        self.assertEqual(urlopen.call_count, 3)

    @patch("collect_rights.sleep")
    @patch("collect_rights.urlopen", side_effect=RemoteDisconnected("closed"))
    def test_exhausted_disconnect_becomes_partition_failure(self, urlopen, sleep):
        with self.assertRaisesRegex(RuntimeError, "RemoteDisconnected"):
            Collector("test").fetch(("11680", "202612"))
        self.assertEqual(urlopen.call_count, 6)

    @patch("collect_rights.sleep")
    def test_final_pass_and_checkpoint(self, sleep):
        import tempfile, os
        import collect_rights as m
        from io import StringIO
        jobs = [("11680","202607"), ("11680","202608")]
        for recovered in (True, False):
            outcomes = [m.TransientFailure("timeout"), [], [] if recovered else m.TransientFailure("timeout")]
            with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, MOLIT_SERVICE_KEY="test"), \
                    patch.object(sys, "argv", ["test","--archive-worktree",tmp,"--mode","backfill","--publish"]), \
                    patch.object(m, "plan", return_value=jobs), patch.object(m,"publish") as publish, \
                    patch.object(m,"load_targets",return_value=[dict(code="11680")]), \
                    patch.object(m,"build_feed",return_value=dict(coverage={},targets={})), \
                    patch.object(m.ThreadPoolExecutor,"submit") as submit, patch("sys.stdout",new_callable=StringIO) as log:
                from concurrent.futures import Future
                def schedule(fn,job,final):
                    f=Future()
                    result=outcomes.pop(0)
                    if isinstance(result,Exception):
                        f.set_exception(result)
                    else:
                        f.set_result(result)
                    return f
                submit.side_effect=schedule
                if recovered:
                    m.main()
                else:
                    with self.assertRaises(SystemExit):
                        m.main()
                    self.assertIn("::warning::",log.getvalue())
                self.assertEqual([c.args[1:] for c in submit.call_args_list],
                                 [(jobs[0],False),(jobs[1],False),(jobs[0],True)])
                self.assertEqual(publish.call_count,2 if recovered else 1)
                self.assertTrue((Path(tmp)/"rights/raw/11680/202608.json.gz").exists())

    @patch("collect_rights.sleep")
    @patch("collect_rights.urlopen", side_effect=RemoteDisconnected("closed"))
    def test_single_final_attempt(self, urlopen, sleep):
        with self.assertRaises(RuntimeError):
            Collector("test").fetch(("11680","202612"), final=True)
        self.assertEqual(urlopen.call_count, 1)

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
