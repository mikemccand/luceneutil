"""Finds which version a Lucene checkout builds, so nobody hard-codes it (and then breaks when Lucene bumps its major version)."""

import re
from pathlib import Path


def get_lucene_version(checkout_path):
  """Returns the version (e.g. "12.0.0-SNAPSHOT") that this Lucene checkout's jars are named with."""
  build_options_path = Path(checkout_path) / "build-options.properties"
  properties = dict(re.findall(r"^\s*(version\.\w+)\s*=\s*(\S+)\s*$", build_options_path.read_text(encoding="utf-8"), re.MULTILINE))
  if "version.release" in properties:
    return properties["version.release"]
  if "version.base" not in properties:
    raise RuntimeError(f"could not find version.base in {build_options_path}")
  return f"{properties['version.base']}-{properties.get('version.suffix', 'SNAPSHOT')}"


def get_module_jar(checkout_path, module):
  """Returns the path of the jar for this module (e.g. "core" or "analysis/common"), making sure it is the version the checkout builds now."""
  version = get_lucene_version(checkout_path)
  jar_path = Path(checkout_path) / "lucene" / module / "build" / "libs" / f"lucene-{module.replace('/', '-')}-{version}.jar"
  if not jar_path.exists():
    raise RuntimeError(f"{jar_path} does not exist; please build it first: cd {checkout_path}; ./gradlew jar")
  return str(jar_path)
