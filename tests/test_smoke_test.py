import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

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

  def test_describe_top_hits(self):
    hits = [(doc_id, "1.5") for doc_id in range(12)]
    self.assertEqual("hits: 0:1.5 1:1.5 2:1.5 3:1.5 4:1.5 5:1.5 6:1.5 7:1.5 8:1.5 9:1.5 ... 12 in all", smokeTest.describe_top_hits(types.SimpleNamespace(hits=hits)))
    self.assertEqual("hits: 7:2.5, facets: a 3; b 2", smokeTest.describe_top_hits(types.SimpleNamespace(hits=[(7, "2.5")], facets=[b"  a 3", b"  b 2"])))
    self.assertEqual("count=17", smokeTest.describe_top_hits(types.SimpleNamespace(countOnlyCount=17, hits=[])))

  def test_describe_changed_hits(self):
    expected = {("Term", "a"): "hits: 1:2.0", ("Term", "b"): "hits: 2:2.0", ("Phrase", "a b"): "hits: 3:1.0"}
    actual = {("Term", "a"): "hits: 1:2.5", ("Term", "b"): "hits: 2:2.0", ("Phrase", "a b"): "hits: 3:1.0"}
    self.assertEqual(
      [
        "Phrase: top 10 are the same for all 1 tasks; only hits below that changed",
        "Term: top 10 changed for 1 of 2 tasks",
        "  a",
        "    old hits: 1:2.0",
        "    new hits: 1:2.5",
      ],
      smokeTest.describe_changed_hits(expected, actual, {"Term", "Phrase"}),
    )

  def test_changed_results_can_be_regolded(self):
    with tempfile.TemporaryDirectory() as temp_dir:
      base_dir = Path(temp_dir)
      tests_dir = base_dir / "tests"
      tests_dir.mkdir()
      step_summary_path = base_dir / "step_summary.md"
      github = {"GITHUB_RUN_ID": "42", "GITHUB_REPOSITORY": "me/luceneutil", "GITHUB_STEP_SUMMARY": str(step_summary_path)}
      with (
        mock.patch.object(smokeTest, "EXPECTED_PATH", tests_dir / smokeTest.EXPECTED_PATH.name),
        mock.patch.object(smokeTest, "EXPECTED_HITS_PATH", tests_dir / smokeTest.EXPECTED_HITS_PATH.name),
        mock.patch.dict(os.environ, github),
      ):
        old = ({"index": {"tokens": 33}, "search": {"Term": "aaaa"}}, {("Term", "a"): "hits: 1:2.0"})
        new = ({"index": {"tokens": 33}, "search": {"Term": "bbbb"}}, {("Term", "a"): "hits: 1:2.5"})
        smokeTest.check_expected_results(base_dir, *old, regold=True)
        smokeTest.check_expected_results(base_dir, *old, regold=False)
        self.assertFalse((base_dir / smokeTest.REGOLD_DIR_NAME).exists())

        with self.assertRaises(smokeTest.SmokeTestError) as raised:
          smokeTest.check_expected_results(base_dir, *new, regold=False)
        for text in (str(raised.exception), step_summary_path.read_text(encoding="utf-8")):
          self.assertIn("old hits: 1:2.0", text)
          self.assertIn("new hits: 1:2.5", text)
          self.assertIn("gh run download 42 -R me/luceneutil", text)

        # the files it saved are what it then accepts
        for path in (base_dir / smokeTest.REGOLD_DIR_NAME).iterdir():
          path.replace(tests_dir / path.name)
        smokeTest.check_expected_results(base_dir, *new, regold=False)
