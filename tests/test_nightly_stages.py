import contextlib
import io
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

SRC = Path(__file__).resolve().parents[1] / "src" / "python"
sys.path.insert(0, str(SRC))

# the real one needs a localconstants.py, which only exists on machines that run benchmarks
fake_constants = types.SimpleNamespace(BASE_DIR="/does/not/exist", BENCH_BASE_DIR=str(SRC.parents[1]), NIGHTLY_REPORTS_DIR="/does/not/exist")
with mock.patch.dict(sys.modules, constants=fake_constants):
  import runNightlyStages


class TestNightlyStages(unittest.TestCase):
  def run_stages(self, **stage_code):
    """Runs one stage for each argument: its name, and the list of python programs it runs."""
    with tempfile.TemporaryDirectory() as temp_dir:
      stages = [runNightlyStages.Stage(name, tuple(("-c", code) for code in codes), cwd=temp_dir) for name, codes in stage_code.items()]
      output = io.StringIO()
      with contextlib.redirect_stdout(output):
        exit_code = runNightlyStages.main(stages, reports_dir=f"{temp_dir}/reports")
      return exit_code, json.loads(Path(temp_dir, "reports", runNightlyStages.STATUS_FILE_NAME).read_text(encoding="utf-8")), output.getvalue()

  def test_all_ok(self):
    exit_code, status, _ = self.run_stages(first=["pass"], second=["pass", "pass"])
    self.assertEqual(0, exit_code)
    self.assertTrue(status["ok"])
    self.assertEqual([("first", True), ("second", True)], [(stage["name"], stage["ok"]) for stage in status["stages"]])

  def test_failure_does_not_stop_later_stages(self):
    exit_code, status, output = self.run_stages(first=["raise SystemExit(3)", "open('skipped', 'w')"], second=["import os; assert not os.path.exists('skipped')"])
    self.assertEqual(1, exit_code)
    self.assertFalse(status["ok"])
    self.assertEqual([False, True], [stage["ok"] for stage in status["stages"]])
    self.assertIn("failed with exit code 3", status["stages"][0]["error"])
    self.assertIn("1 of 2 stages FAILED: first", output)

  def test_killed(self):
    _, status, _ = self.run_stages(first=["import os, signal; os.kill(os.getpid(), signal.SIGKILL)"])
    self.assertIn("killed by signal 9", status["stages"][0]["error"])
