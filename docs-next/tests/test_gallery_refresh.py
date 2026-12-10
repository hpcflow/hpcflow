"""Refreshing source snapshots must preserve the authored gallery."""

from contextlib import redirect_stdout
import io
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import build
from ruamel.yaml import YAML


class GalleryRefreshTests(unittest.TestCase):
    def test_gallery_snapshots_match_selection_and_normalized_hashes(self):
        root = Path(__file__).resolve().parents[1]
        manifest = json.loads((root / "source-manifest.json").read_text(encoding="utf-8"))
        yaml = YAML(typ="safe")
        for app, stems in build.WORKFLOWS.items():
            expected_paths = {f"{app}/data/workflows/{stem}.yaml" for stem in stems}
            self.assertEqual(set(manifest[app]["normalized_sha256"]), expected_paths)
            for stem in stems:
                with self.subTest(app=app, workflow=stem):
                    content = (root / app / "examples" / f"{stem}.yaml").read_text(
                        encoding="utf-8"
                    )
                    self.assertEqual(
                        hashlib.sha256(content.encode("utf-8")).hexdigest(),
                        manifest[app]["normalized_sha256"][
                            f"{app}/data/workflows/{stem}.yaml"
                        ],
                    )
                    self.assertTrue(yaml.load(content)["tasks"])
                    self.assertTrue((root / app / "workflows" / f"{stem}.rst").is_file())

    def test_refresh_updates_sources_without_rewriting_authored_pages(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repo = root / "repo"
            docs = root / "docs-next"
            data = repo / "hpcflow/data"
            (data / "workflows").mkdir(parents=True)
            template = (
                "tasks:\n  - schema: test_t1_conditional_OS\n    inputs: {p1: 101}\n"
            )
            (data / "workflows/workflow_1.yaml").write_text(template, encoding="utf-8")
            (data / "template_components").mkdir()
            for name in ("parameters", "task_schemas", "environments", "command_files"):
                (data / "template_components" / f"{name}.yaml").write_text(
                    "- type: example\n", encoding="utf-8"
                )
            pages = docs / "hpcflow/workflows"
            pages.mkdir(parents=True)
            authored = {
                "index.rst": "Authored themed index\n",
                "local-workflows.rst": "Authored theme guidance\n",
                "workflow_1.rst": "Authored workflow explanation\n",
            }
            for name, content in authored.items():
                (pages / name).write_text(content, encoding="utf-8")
            with (
                patch.object(build, "ROOT", docs),
                patch.object(
                    build.subprocess, "check_output", side_effect=["a" * 40, ""]
                ),
                redirect_stdout(io.StringIO()),
            ):
                build.refresh({"hpcflow": repo})
            for name, content in authored.items():
                self.assertEqual((pages / name).read_text(encoding="utf-8"), content)
            self.assertEqual(
                (docs / "hpcflow/examples/workflow_1.yaml").read_text(encoding="utf-8"),
                template,
            )
            provenance = (pages / "_sources/workflow_1.rst.inc").read_text(
                encoding="utf-8"
            )
            self.assertIn("a" * 40, provenance)
            manifest = json.loads(
                (docs / "source-manifest.json").read_text(encoding="utf-8")
            )
            self.assertFalse(manifest["hpcflow"]["data_has_local_changes"])
            self.assertIn(
                "hpcflow/data/workflows/workflow_1.yaml", manifest["hpcflow"]["sha256"]
            )


if __name__ == "__main__":
    unittest.main()
