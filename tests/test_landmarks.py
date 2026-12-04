import sys
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from update_site_transactions import historical_jobs, sale_identity_matches, observed_profiles


class LandmarkTests(unittest.TestCase):
    def test_identity_requires_exact_dong_and_lot_or_complex_id(self):
        rule = {'dong': '반포동', 'lots': ['1-1'], 'sequences': ['11650-9999']}
        self.assertTrue(sale_identity_matches({'umdNm': '반포동', 'jibun': '1-1'}, rule))
        self.assertTrue(sale_identity_matches({'umdNm': '반포동', 'aptSeq': '11650-9999'}, rule))
        self.assertFalse(sale_identity_matches({'umdNm': '반포동', 'jibun': '1-2'}, rule))
        self.assertFalse(sale_identity_matches({'umdNm': '잠원동', 'jibun': '1-1'}, rule))

    def test_shared_backfill_reuses_existing_archive_and_saved_partitions(self):
        a = dict(code='11650', n='A', saleHistoryStart='2024-01', landmark=True)
        b = {**a, 'n': 'B'}
        result = historical_jobs([a,b], date(2025,1,31), '2025-01',
                                 {('11650','202403','A')}, {'11650/202401'})
        self.assertNotIn(('11650','202401'), result)
        self.assertEqual(result[('11650','202402')], {'A','B'})
        self.assertEqual(result[('11650','202403')], {'B'})

    def test_exact_areas_are_grouped_without_inventing_hoped_for_type(self):
        profiles = observed_profiles([{'id':'76','label':'76㎡급','lo':76,'hi':77,'exactAreas':[76.5]}],
                                     [76.79, 81.25, 76.5])
        self.assertEqual([(p['id'],p['exactAreas']) for p in profiles], [('76',[76.5,76.79]),('81',[81.25])])


if __name__ == '__main__':
    unittest.main()
