import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from io import BytesIO, StringIO
from datetime import date

spec = importlib.util.spec_from_file_location('updater', Path(__file__).resolve().parents[1]/'scripts/update_site_transactions.py')
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class RefreshTests(unittest.TestCase):
    def test_retry_transient_errors_without_secrets(self):
        errors = [m.HTTPError("secret", 503, "secret", {"Retry-After": "9"}, None),
                  m.URLError(TimeoutError("secret")), BytesIO(b"<bad>"),
                  BytesIO(b"<r><resultCode>00</resultCode><totalCount>0</totalCount></r>")]
        with patch.object(m, "urlopen", side_effect=errors), patch.object(m.time, "sleep") as sleep, patch("sys.stdout", new_callable=StringIO) as log:
            self.assertEqual(m.site_page("secret", "11110", "202612", 1), (0, []))
            self.assertEqual([c.args[0] for c in sleep.call_args_list], [9, 5, 12])
            for text in ("HTTP 503", "TimeoutError", "XML parse"):
                self.assertIn(text, log.getvalue())
            self.assertNotIn("secret", log.getvalue())

    def test_stop_on_auth_or_retry_exhaustion(self):
        for error, count in [(m.HTTPError("secret", 403, "secret", {}, None), 1), (TimeoutError("secret"), 6)]:
            with patch.object(m, "urlopen", side_effect=error) as request, patch.object(m.time, "sleep"), patch("sys.stdout"):
                with self.assertRaises(m.CollectionError) as caught:
                    m.site_page("secret", "11110", "202612", 1)
                self.assertNotIn("secret", str(caught.exception))
                self.assertEqual(request.call_count, count)

    def test_archive_freshness_and_oldest_audit(self):
        jobs = [('11170', month) for month in ('202501','202502','202503','202506','202507','202512')]
        seed = dict(asOf='2025-12-14', trackedTargets=[dict(code='11170', n='A')],
                    automaticCoverage=[dict(region=c, month=t) for c,t in jobs])
        archive = {'11170/'+month: dict(checkedAt='2025-12-'+day+'T08:00:00+09:00')
                   for month,day in [('202501','13'),('202503','15'),('202507','15'),('202512','16')]}
        reads, kept = m.reuse_plan(jobs, date(2025,12,15), seed, {('11170','a'): 'A'}, archive)
        self.assertEqual(set(reads), {jobs[2], jobs[5]})
        self.assertEqual(set(kept), {jobs[1], jobs[3]})
        self.assertEqual(kept[jobs[1]]['checkedOn'], '2025-12-14')
        self.assertFalse(m.reuse_plan(jobs, date(2025,12,15), seed, {}, archive)[1])
        self.assertEqual(m.reuse_plan(jobs, date(2026,2,1), seed, {('11170','a')}, archive), ({}, {}))

    def row(self, **overrides):
        row = dict.fromkeys(m.COLS, '')
        row.update({'지역코드':'41135','단지명':'산운마을11단지(판교포레라움)','거래일':'2026-09-01','전용면적':'51.16','층':'1','거래금액(만원)':'142000'})
        row.update(overrides)
        return row

    def test_replacement_preserves_separate_identical_contracts(self):
        old = [self.row(), self.row(**{'거래일':'2020-01-01'})]
        fresh = [self.row(**{'거래금액(만원)':'141000'}),self.row(**{'거래금액(만원)':'141000'})]
        result = m.replace_months(old,fresh,{('41135','202609')})
        self.assertEqual(len(result),3)
        self.assertEqual([r['거래금액(만원)'] for r in result].count('141000'),2)

    def test_cancellation_variants(self):
        for field,value in [('해제사유발생일','26.10.01'),('기타_cdealDay','20261001'),('해제여부','Y')]:
            self.assertTrue(m.cancelled(self.row(**{field:value})))
        self.assertFalse(m.cancelled(self.row()))

    def test_pagination_and_failure(self):
        calls = []
        def page(key,code,month,n):
            calls.append(n)
            return 3, [{'n':1},{'n':2}] if n==1 else [{'n':3}]
        self.assertEqual(len(m.fetch_month('not-a-key','41135','202609',page)),3)
        self.assertEqual(calls,[1,2])
        with self.assertRaises(m.CollectionError):
            m.fetch_month('not-a-key','41135','202609',lambda *a:(3,[]))
        with self.assertRaises(m.CollectionError):
            m.fetch_month('not-a-key','41135','202609',lambda *a:(1,[{},{}]))

    def test_partial_refresh_preserves_failed_month_and_date(self):
        import os, sys, tempfile
        from unittest.mock import patch
        seed = dict(note='',asOf='2026-10-02',includedRows=1,complexes=[dict(code='41135',n=self.row()['단지명'])],
                    automaticCoverage=[dict(region='41135',month='202609',checkedOn='2026-10-01')])
        def fetch(key, code, month, fetcher):
            if month == '202609':
                raise m.TemporaryFailure('timeout')
            return []
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ,MOLIT_SERVICE_KEY='test'), patch.object(
                sys,'argv',['test','--data-dir',tmp]), patch.object(m,'load_previous', return_value=(seed,[self.row()])), patch.object(
                m,'catalog_candidates',return_value=[]), patch.object(m,'EXTRA_TARGETS',{}), patch.object(
                m,'months',return_value=['202609','202610']), patch.object(m,'fetch_month',side_effect=fetch) as api, patch.object(
                m,'summarize',side_effect=lambda seed,rows,day,cutoff,coverage:dict(seed,automaticCoverage=coverage,rawRows=len(rows))):
            m.main()
            bundle=json.loads((Path(tmp)/'latest.json').read_text(encoding='utf8'))
            self.assertEqual(api.call_count,3)
            self.assertIn('142000',bundle['transactionsCsv'])
            self.assertEqual(bundle['snapshot']['pendingRefresh'],['41135/202609'])
            self.assertEqual(bundle['snapshot']['automaticCoverage'][0]['checkedOn'],'2026-10-01')

    def test_empty_replacement_aborts(self):
        with self.assertRaises(m.CollectionError):
            m.replace_months([self.row()],[],{('41135','202609')})

    def test_normalization_and_invalid_date(self):
        target = {('41135',m.norm('산운마을11단지(판교포레라움)')):'산운마을11단지(판교포레라움)'}
        item = {'aptNm':'산운마을11단지판교포레라움','dealYear':'2026','dealMonth':'9','dealDay':'1','excluUseAr':'51.16','floor':'1','dealAmount':'142,000','cdealType':'O','dealingGbn':'직거래'}
        row = m.normalize(item,'41135','202609',target,'2026-10-26')
        self.assertTrue(m.cancelled(row))
        self.assertEqual(row['거래유형'],'직거래')
        with self.assertRaises(m.CollectionError):
            m.normalize(item,'41135','202610',target,'2026-10-26')

    def test_seed_summary_all_complexes_and_separate_sizes(self):
        import csv, gzip, io
        seed = json.loads(gzip.decompress((m.ROOT/'site-data/seed-market.json.gz').read_bytes()).decode('utf-8'))
        text = gzip.decompress((m.ROOT/'site-data/seed-transactions.csv.gz').read_bytes()).decode('utf-8-sig')
        rows = list(csv.DictReader(io.StringIO(text)))
        result = m.summarize(seed,rows,'2026-10-26',date(2026,10,25),[])
        self.assertEqual(result['includedRows'],7655)
        self.assertEqual(len(result['complexes']),23)
        self.assertEqual(result['kbAsOf'],'2026-10-21')
        self.assertEqual([result['complexes'][i]['lo'] for i in [8,9,13]],[51,50,49])
        self.assertEqual(seed['asOf'],'2026-10-21')
        self.assertEqual(len(m.bundle_data(result,rows)['csvSha256']),64)

if __name__ == '__main__':
    unittest.main()
