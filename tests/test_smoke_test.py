import sys
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src" / "python"
sys.path.insert(0, str(SRC))

import smokeTest

CHECK_INDEX_LOG = """
1 of 2: name=_a maxDoc=100
    test: terms, freq, prox...OK [10 terms; 20 terms/docs pairs; 30 tokens] [took 0.1 sec]
    test: stored fields.......OK [300 total field count; avg 3.0 fields per doc] [took 0.1 sec]
    test: docvalues...........OK [24 docvalues fields; 1 BINARY] [took 0.1 sec]
    test: points..............OK [4 fields, 400 points] [took 0.1 sec]
    test: vectors.............OK [1 fields, 100 vectors] [took 0.1 sec]
2 of 2: name=_b maxDoc=50
    test: terms, freq, prox...OK [1 terms; 2 terms/docs pairs; 3 tokens] [took 0.1 sec]
    test: stored fields.......OK [150 total field count; avg 3.0 fields per doc] [took 0.1 sec]
    test: docvalues...........OK [24 docvalues fields; 1 BINARY] [took 0.1 sec]
    test: points..............OK [4 fields, 200 points] [took 0.1 sec]
    test: vectors.............OK [1 fields, 50 vectors] [took 0.1 sec]
"""


class TestSmokeTest(unittest.TestCase):
  def test_summarize_index(self):
    self.assertEqual(
      {
        "segments": 2,
        "documents": 150,
        "terms": 11,
        "terms/docs pairs": 22,
        "tokens": 33,
        "stored fields": 450,
        "points": 600,
        "vectors": 150,
        "doc values fields per segment": "24 docvalues fields; 1 BINARY",
      },
      smokeTest.summarize_index(CHECK_INDEX_LOG),
    )

  def test_describe_differences(self):
    expected = {"index": {"tokens": 33}, "search": {"Term": "aaaa", "Phrase": "bbbb"}}
    self.assertEqual([], smokeTest.describe_differences(expected, expected))
    actual = {"index": {"tokens": 66}, "search": {"Term": "aaaa", "Fuzzy1": "cccc"}}
    self.assertEqual(
      ["index: tokens: expected 33 but saw 66", "search: Fuzzy1: expected None but saw cccc", "search: Phrase: expected bbbb but saw None"],
      smokeTest.describe_differences(expected, actual),
    )

  def test_task_categories(self):
    categories = smokeTest.read_task_categories()
    self.assertIn("Term", categories)
    self.assertGreater(len(categories), 100)
