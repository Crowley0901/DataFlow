import unittest
from pathlib import Path
from streamlit.testing.v1 import AppTest

class AppTests(unittest.TestCase):
    def test_sample_ui_and_cleaning(self):
        app=AppTest.from_file(str(Path(__file__).resolve().parents[1]/ 'app.py'),default_timeout=30).run()
        self.assertFalse(app.exception)
        self.assertEqual(app.metric[0].value,'152')
        self.assertEqual(app.metric[5].value,'150')
        next(r for r in app.radio if r.label == 'Missing values').set_value('Fill numeric fields with median').run()
        self.assertFalse(app.exception)
        self.assertEqual(app.metric[6].value,'1')
