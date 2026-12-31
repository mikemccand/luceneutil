import contextlib
import io
import json
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

SRC = Path(__file__).resolve().parents[1] / "src" / "python"
sys.path.insert(0, str(SRC))

import githubPRCounts


def response(body):
  return io.BytesIO(body.encode("utf-8"))


def counts(total_count, incomplete_results=False):
  return response(json.dumps({"total_count": total_count, "incomplete_results": incomplete_results, "items": []}))


class TestGitHubPRCounts(unittest.TestCase):
  def fetch(self, side_effect):
    """Runs count_open_and_closed with these canned responses (or exceptions), one per http request."""
    with (
      mock.patch.object(githubPRCounts.urllib.request, "urlopen", side_effect=side_effect) as urlopen,
      mock.patch.object(githubPRCounts.time, "sleep"),
      contextlib.redirect_stdout(io.StringIO()),
    ):
      result = githubPRCounts.count_open_and_closed()
    return result, [call.args[0].full_url for call in urlopen.call_args_list]

  def test_open_and_closed(self):
    result, urls = self.fetch([counts(438), counts(4781)])
    self.assertEqual((438, 4781), result)
    self.assertIn("is%3Aopen", urls[0])
    self.assertIn("is%3Aclosed", urls[1])

  def test_retries(self):
    result, urls = self.fetch([urllib.error.URLError("connection refused"), response("<html>"), counts(438), counts(12, incomplete_results=True), counts(4781)])
    self.assertEqual((438, 4781), result)
    self.assertEqual(5, len(urls))

  def test_failure_never_raises(self):
    result, urls = self.fetch(urllib.error.URLError("connection refused"))
    self.assertEqual((None, None), result)
    self.assertEqual(2 * githubPRCounts.ATTEMPT_COUNT, len(urls))

  def test_correct(self):
    self.assertEqual((435, 4774), githubPRCounts.correct("2026-12-30", None, None))
    self.assertEqual((97, 1003), githubPRCounts.correct("2022-09-13", 97, None))
    self.assertEqual((298, 3883), githubPRCounts.correct("2026-04-27", 0, 0))
    # nights we have no correction for keep what they recorded
    self.assertEqual((5, 20), githubPRCounts.correct("2021-03-19", 5, 20))
    self.assertEqual((None, None), githubPRCounts.correct("2027-02-01", None, None))
