import unittest
from pathlib import Path
from io import BytesIO
import pandas as pd
from pandas.testing import assert_frame_equal
from dataflow.engine import load_table, summary, anomalies, clean, profile

class EngineTests(unittest.TestCase):
    def setUp(self):
        self.df = pd.DataFrame({'amount':[10,11,12,13,14,15,16,1000,None,10], 'region':[' A ','B','C','D','E','F','G','H','I',' A ']})
    def test_sample(self):
        path=Path(__file__).resolve().parents[1]/'data'/'sales_demo.csv'
        s=summary(load_table(path.read_bytes(),path.name))
        self.assertEqual(s['rows'],152); self.assertEqual(s['duplicates'],2); self.assertGreaterEqual(s['outliers'],1)
    def test_csv(self):
        self.assertEqual(load_table(b'a,b\n1,2\n','x.csv').shape,(1,2))
    def test_xlsx(self):
        f=BytesIO(); self.df.to_excel(f,index=False); self.assertEqual(load_table(f.getvalue(),'x.xlsx').shape,self.df.shape)
    def test_invalid(self):
        for raw,name in [(b'', 'a.csv'),(b'abc','a.exe'),(b'a,b\n','empty.csv')]:
            with self.assertRaises(ValueError): load_table(raw,name)
    def test_anomaly(self):
        self.assertIn(1000, anomalies(self.df)['value'].tolist())
    def test_no_false_constant_flags(self):
        self.assertTrue(anomalies(pd.DataFrame({'a':[2]*30})).empty)
    def test_cleanup(self):
        snapshot=self.df.copy(deep=True)
        result,events=clean(self.df,duplicates=True,whitespace=True,missing='median')
        self.assertEqual(len(result),9); self.assertFalse(result.amount.isna().any()); self.assertEqual(result.region.iloc[0],'A'); self.assertEqual(len(events),3); assert_frame_equal(snapshot,self.df)
    def test_drop(self):
        result,_=clean(self.df,duplicates=False,whitespace=False,missing='drop'); self.assertEqual(len(result),9)
    def test_profile(self):
        self.assertEqual(profile(self.df).missing.tolist(),[1,0])

if __name__=='__main__': unittest.main()
