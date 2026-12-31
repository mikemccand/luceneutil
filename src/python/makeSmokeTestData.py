"""Makes the tiny, synthetic (random, but always the same) corpus that smokeTest.py runs the nightly benchmarks on.

The real corpus is far too big for a CI machine.  Here the documents' words come from the nightly tasks file itself, with a
Zipf-like distribution, so that every task matches some documents.
"""

import collections
import datetime
import gzip
import random
import re
import sys
from pathlib import Path

import numpy as np

SEED = 17
VECTOR_DIMENSIONS = 1024
NUM_QUERY_VECTORS = 2000
NUM_RARE_WORDS = 20000
MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")

LINE_DOCS_FILE_NAME = "smoke-lines.txt"
DOC_VECTORS_FILE_NAME = "smoke.docs.vec"
QUERY_VECTORS_FILE_NAME = "smoke.queries.vec"
GEONAMES_FILE_NAME = "smoke-geonames.txt"
# runFacetsBenchmark.py hard-codes this name
NAD_FILE_NAME = "NAD_taxonomy.txt.gz"


def read_task_words(tasks_path):
  """Returns every word the tasks search for, most frequent first."""
  words = []
  with open(tasks_path, encoding="utf-8") as f:
    for line in f:
      if line.startswith("#") or ":" not in line:
        continue
      query = line.split(":", 1)[1].split("#", 1)[0]
      # e.g. +filter=5%
      query = re.sub(r"\+\w+=\S+", "", query)
      words.extend(re.findall(r"[a-z0-9]+", query.lower()))
  return [word for word, _ in collections.Counter(words).most_common()]


def write_line_docs(path, tasks_path, num_docs):
  vocabulary = read_task_words(tasks_path) + [f"w{i:05d}" for i in range(NUM_RARE_WORDS)]
  probabilities = 1 / np.arange(1, len(vocabulary) + 1) ** 0.9
  probabilities /= probabilities.sum()

  np_random = np.random.default_rng(SEED)
  py_random = random.Random(SEED)
  first_date = datetime.datetime(2004, 1, 1)
  range_sec = (datetime.datetime(2011, 1, 16) - first_date).total_seconds()

  with open(path, "w", encoding="utf-8") as f:
    f.write("FIELDS_HEADER_INDICATOR###\tdoctitle\tdocdate\tbody\tRandomLabel\n")
    for i in range(num_docs):
      words = [vocabulary[w] for w in np_random.choice(len(vocabulary), size=int(np_random.integers(60, 200)), p=probabilities)]
      # more recent dates are more frequent, like Wikipedia
      date = first_date + datetime.timedelta(seconds=int(range_sec * py_random.random() ** 0.3))
      date_string = f"{date.day:02d}-{MONTHS[date.month - 1]}-{date:%Y %H:%M:%S}.000"
      f.write(f"Title {i} {words[0]}\t{date_string}\t{' '.join(words)}\t{words[1]}\n")


def write_vectors(path, count, seed):
  vectors = np.random.default_rng(seed).standard_normal((count, VECTOR_DIMENSIONS), dtype=np.float32)
  vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
  vectors.tofile(path)


def write_geonames(path, num_docs):
  """Tab separated, 19 columns, like https://download.geonames.org/export/dump/allCountries.zip."""
  py_random = random.Random(SEED)
  with open(path, "w", encoding="utf-8") as f:
    for i in range(num_docs):
      name = f"Place {py_random.randrange(1000)} {i}"
      f.write(
        "\t".join(
          (
            str(1000000 + i),
            name,
            name.lower(),
            f"{name} town,{name} city",
            f"{py_random.uniform(-90, 90):.5f}",
            f"{py_random.uniform(-180, 180):.5f}",
            "P",
            "PPL",
            "US",
            "",
            f"{py_random.randrange(50):02d}",
            f"{py_random.randrange(200):03d}",
            "",
            "",
            str(py_random.randrange(1000000)),
            "",
            str(py_random.randrange(3000)),
            "America/New_York",
            "2012-01-18",
          )
        )
        + "\n"
      )


def write_nad(path, num_docs):
  """Lines of state,county,street,address; see generateNADTaxonomies.py."""
  py_random = random.Random(SEED)
  # mtime=0 so the file is the same every time
  with gzip.GzipFile(path, "wb", mtime=0) as f:
    for _ in range(num_docs):
      # the benchmark asks for the children of TX
      state = py_random.choice(("TX", "CA", "MA", "NY"))
      county = py_random.randrange(50)
      f.write(f"{state},county{county},street{py_random.randrange(300)},{py_random.randrange(2000)}\n".encode())


def make_smoke_test_data(data_dir, tasks_path, num_docs):
  data_dir = Path(data_dir)
  data_dir.mkdir(parents=True, exist_ok=True)
  write_line_docs(data_dir / LINE_DOCS_FILE_NAME, tasks_path, num_docs)
  write_vectors(data_dir / DOC_VECTORS_FILE_NAME, num_docs, SEED)
  write_vectors(data_dir / QUERY_VECTORS_FILE_NAME, NUM_QUERY_VECTORS, SEED + 1)
  write_geonames(data_dir / GEONAMES_FILE_NAME, num_docs)
  write_nad(data_dir / NAD_FILE_NAME, num_docs)


if __name__ == "__main__":
  if len(sys.argv) != 4:
    print("\nUsage: python3 src/python/makeSmokeTestData.py /path/to/data /path/to/wikinightly.tasks num_docs\n")
    sys.exit(1)
  make_smoke_test_data(sys.argv[1], sys.argv[2], int(sys.argv[3]))
