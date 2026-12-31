import sys
import tempfile
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src" / "python"
sys.path.insert(0, str(SRC))

import lucene_version


class TestLuceneVersion(unittest.TestCase):
  def setUp(self):
    temp_dir = tempfile.TemporaryDirectory()
    self.addCleanup(temp_dir.cleanup)
    self.checkout = Path(temp_dir.name)

  def write_build_options(self, text):
    (self.checkout / "build-options.properties").write_text(text, encoding="utf-8")

  def test_snapshot(self):
    self.write_build_options("# version.base=9.0.0\nversion.base=12.0.0\n\nversion.suffix=SNAPSHOT\n# version.release=\n")
    self.assertEqual("12.0.0-SNAPSHOT", lucene_version.get_lucene_version(self.checkout))

  def test_release(self):
    self.write_build_options("version.base=12.0.0\nversion.release=11.1.0\n")
    self.assertEqual("11.1.0", lucene_version.get_lucene_version(self.checkout))

  def test_ignores_old_jar(self):
    self.write_build_options("version.base=12.0.0\nversion.suffix=SNAPSHOT\n")
    libs = self.checkout / "lucene" / "core" / "build" / "libs"
    libs.mkdir(parents=True)
    (libs / "lucene-core-11.0.0-SNAPSHOT.jar").touch()
    with self.assertRaisesRegex(RuntimeError, r"lucene-core-12\.0\.0-SNAPSHOT\.jar does not exist"):
      lucene_version.get_module_jar(self.checkout, "core")
    new_jar = libs / "lucene-core-12.0.0-SNAPSHOT.jar"
    new_jar.touch()
    self.assertEqual(str(new_jar), lucene_version.get_module_jar(self.checkout, "core"))
