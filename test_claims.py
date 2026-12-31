import unittest
from pyspark.sql import SparkSession
from claims import SAMPLE, SCHEMA, refine, totals

class TestClaims(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master('local[2]').appName('claims-test')
                     .config('spark.sql.shuffle.partitions','2').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')
        raw = cls.spark.createDataFrame(SAMPLE*2, SCHEMA)
        silver, bad = refine(raw)
        cls.latest = {r.claim:r for r in silver.cache().collect()}
        cls.errors = [r.reason for r in bad.collect()]
        cls.results = {r.product:r for r in totals(silver).collect()}

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_replay(self):
        self.assertEqual(set(self.latest),{'C1','C2','C3'})

    def test_late_revision(self):
        self.assertEqual(self.latest['C2'].revision,3)

    def test_closure(self):
        self.assertEqual(self.latest['C1'].status,'CLOSED')

    def test_conflict(self):
        self.assertEqual(self.errors.count('conflicting_revision'),2)

    def test_bad_reserve(self):
        self.assertIn('invalid_reserve',self.errors)

    def test_bad_status(self):
        self.assertIn('invalid_status',self.errors)

    def test_open_only(self):
        self.assertEqual(self.results['MOTOR'].open_claims,1)

    def test_total(self):
        self.assertEqual(sum(r.reserve_paise for r in self.results.values()),620000)

    def test_no_stale_fallback(self):
        rows=[('C7',1,'FIRE','OPEN',200),('C7',2,'FIRE','CLOSED',200),
              ('C8',None,'FIRE','OPEN',100),(None,1,'FIRE','OPEN',100),
              ('C9',1,None,'OPEN',100)]
        clean, bad=refine(self.spark.createDataFrame(rows,SCHEMA))
        self.assertEqual(clean.count(),0)
        self.assertEqual({r.reason for r in bad.collect()},
                         {'invalid_revision','invalid_id','invalid_product','nonzero_closed'})

if __name__=='__main__':
    unittest.main()
