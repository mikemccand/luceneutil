"""Runs all of the nightly benchmarks, one stage after another, and reports which failed.

The stages do not depend on each other, so when one fails we still run the rest: it used to be that one failure cost us
that night's data for every benchmark that had not run yet.  At the end this writes nightly_status.json next to the charts,
prints a summary, and exits non-zero if any stage failed.

scripts/beast3.nightly.strict.cmd runs this, after updating the Lucene and luceneutil clones.
"""

import dataclasses
import datetime
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import constants

LUCENE_CHECKOUT = f"{constants.BASE_DIR}/trunk.nightly"
PYTHON_DIR = f"{constants.BENCH_BASE_DIR}/src/python"
STATUS_FILE_NAME = "nightly_status.json"


@dataclasses.dataclass(frozen=True)
class Stage:
  """One or more python commands (each a list of arguments).  If one fails, the rest of its stage is skipped."""

  name: str
  commands: tuple[tuple[str, ...], ...]
  cwd: str = constants.BENCH_BASE_DIR


STAGES = (
  # do this one first so that nightlyBench.py picks up its chart:
  Stage("gradle test", (("-u", f"{PYTHON_DIR}/runNightlyGradleTestPrecommit.py"),)),
  # -strict so that we hear about a failed stored fields, NAD facets or KNN benchmark too
  Stage("nightlyBench", (("-uO", f"{PYTHON_DIR}/nightlyBench.py", "-run", "-strict"),)),
  Stage("analyzers", (("-uO", f"{PYTHON_DIR}/runAnalyzerPerf.py"), ("-uO", f"{PYTHON_DIR}/sumAnalyzerPerf.py"))),
  Stage("geo", (("-u", f"{PYTHON_DIR}/runGeoBenches.py", "-nightly", "-reindex"), ("-u", f"{PYTHON_DIR}/writeGeoGraphs.py")), cwd=f"{LUCENE_CHECKOUT}/lucene"),
  Stage("NYC taxis", (("-u", f"{PYTHON_DIR}/sparsetaxis/nightly.py"),)),
)


def run_stage(stage):
  """Returns this stage's status, as a dict.  Never raises."""
  print(f"\n{datetime.datetime.now():%Y-%m-%d %H:%M:%S}: start stage {stage.name}", flush=True)
  start_time_sec = time.time()
  error = None
  for args in stage.commands:
    command = [sys.executable, *args]
    print(f"RUN: {' '.join(command)}, cwd={stage.cwd}", flush=True)
    try:
      exit_code = subprocess.run(command, cwd=stage.cwd, check=False).returncode
    except OSError as e:
      error = f"could not run {args[1]}: {e}"
      break
    if exit_code != 0:
      error = f"{Path(args[1]).name} failed with exit code {exit_code}"
      if exit_code < 0:
        # e.g. -9: maybe the kernel's out-of-memory killer
        error = f"{Path(args[1]).name} was killed by signal {-exit_code}"
      break

  took_sec = time.time() - start_time_sec
  print(f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}: stage {stage.name} {'OK' if error is None else 'FAILED: ' + error}; took {took_sec:.1f} sec", flush=True)
  return {"name": stage.name, "ok": error is None, "error": error, "took_sec": round(took_sec, 1)}


def git_revision(clone_dir):
  return subprocess.run(["git", "-C", clone_dir, "rev-parse", "HEAD"], check=False, capture_output=True, text=True).stdout.strip()


def write_status(path, status):
  # write + rename so nobody sees half a file
  tmp_path = f"{path}.tmp"
  with open(tmp_path, "w", encoding="utf-8") as f:
    json.dump(status, f, indent=2)
    f.write("\n")
  shutil.move(tmp_path, path)


def main(stages=STAGES, reports_dir=constants.NIGHTLY_REPORTS_DIR):
  """Returns the process exit code."""
  start = datetime.datetime.now().astimezone()
  # a later stage can pull newer revisions, so save these now
  status = {"start": start.isoformat(timespec="seconds"), "lucene_revision": git_revision(LUCENE_CHECKOUT), "luceneutil_revision": git_revision(constants.BENCH_BASE_DIR)}
  status["stages"] = [run_stage(stage) for stage in stages]
  status["end"] = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
  failed = [stage["name"] for stage in status["stages"] if not stage["ok"]]
  status["ok"] = len(failed) == 0

  os.makedirs(reports_dir, exist_ok=True)
  write_status(f"{reports_dir}/{STATUS_FILE_NAME}", status)

  print("\nNightly benchmarks summary:")
  for stage in status["stages"]:
    print(f"  {'OK    ' if stage['ok'] else 'FAILED'} {stage['name']} ({stage['took_sec'] / 3600:.2f} hours){'' if stage['ok'] else ': ' + stage['error']}")
  if failed:
    print(f"\n{len(failed)} of {len(stages)} stages FAILED: {', '.join(failed)}")
    return 1
  return 0


if __name__ == "__main__":
  sys.exit(main())
