"""Download bundles reproduce shipped examples and reject drift."""

import hashlib
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import shared_docs
from sphinx.errors import ConfigError


class TeachingSnapshotsTests(unittest.TestCase):
    def test_checked_in_snapshots_match_source_hashes(self):
        root = Path(shared_docs.__file__).parent
        manifest = json.loads((root / "teaching-manifest.json").read_text())
        for app, spec in manifest.items():
            for filename, expected in spec["sha256"].items():
                content = (root / app / "examples" / spec["demo"] / filename).read_text(
                    encoding="utf-8"
                )
                self.assertEqual(
                    hashlib.sha256(content.encode("utf-8")).hexdigest(), expected
                )

    def test_download_keeps_bundle_directory_and_has_no_runner(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / "site/examples/demo"
            directory.mkdir(parents=True)
            contents = {
                "demo.yaml": "tasks: []\n",
                "calculate.py": "def calculate(): pass\n",
            }
            for name, content in contents.items():
                (directory / name).write_text(content, encoding="utf-8")
            # Teaching edits and test metadata must not become user entry points.
            (directory / "paired.yaml").write_text("- schema: other\n")
            manifest = {
                "app": {
                    "demo": "demo",
                    "sha256": {
                        name: hashlib.sha256(content.encode()).hexdigest()
                        for name, content in contents.items()
                    },
                }
            }
            (root / "teaching-manifest.json").write_text(json.dumps(manifest))
            with patch.object(shared_docs, "ROOT", root):
                shared_docs.prepare_downloads(SimpleNamespace(srcdir=root / "site"))
                with ZipFile(directory.with_suffix(".zip")) as archive:
                    self.assertEqual(
                        set(archive.namelist()), {"demo/demo.yaml", "demo/calculate.py"}
                    )
                (directory / "calculate.py").write_text("changed")
                with self.assertRaises(ConfigError):
                    shared_docs.prepare_downloads(SimpleNamespace(srcdir=root / "site"))


if __name__ == "__main__":
    unittest.main()
