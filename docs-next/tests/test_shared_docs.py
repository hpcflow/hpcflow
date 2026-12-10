"""Check the boundaries between upstream prose and downstream snapshots."""

from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared_docs import export, initialise, read_sources
from sphinx.errors import ConfigError


class SharedDocumentationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "upstream"
        self.source.mkdir()
        self.fragment = self.source / "concept.rst.inc"
        self.fragment.write_text("Original explanation.\n", encoding="utf-8")
        self.site = self.root / "downstream"
        self.snapshot = self.site / "_shared"
        self.update_snapshot()
        self.app = SimpleNamespace(srcdir=str(self.site))
        self.config = SimpleNamespace(shared_docs_snapshot="_shared")
        environment = patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        os.environ.pop("HPCFLOW_DOCS_SHARED_ROOT", None)

    def update_snapshot(self):
        with redirect_stdout(io.StringIO()):
            export(self.source, self.snapshot)

    def test_upstream_edits_wait_for_explicit_downstream_update(self):
        self.fragment.write_text("Revised explanation.\n", encoding="utf-8")
        initialise(self.app, self.config)
        self.assertEqual(Path(self.config.shared_docs_root), self.snapshot)
        self.assertEqual(
            read_sources(self.snapshot)["concept.rst.inc"], "Original explanation.\n"
        )
        self.update_snapshot()
        initialise(self.app, self.config)
        self.assertEqual(
            read_sources(self.snapshot)["concept.rst.inc"], "Revised explanation.\n"
        )

    def test_snapshot_edits_are_rejected_until_reexported(self):
        (self.snapshot / "concept.rst.inc").write_text(
            "Unrecorded edit.\n", encoding="utf-8"
        )
        with self.assertRaises(ConfigError):
            initialise(self.app, self.config)

    def test_local_override_previews_upstream_without_updating_lock(self):
        original_lock = (self.snapshot / "lock.json").read_bytes()
        self.fragment.write_text("Local draft.\n", encoding="utf-8")
        with patch.dict(os.environ, {"HPCFLOW_DOCS_SHARED_ROOT": str(self.source)}):
            initialise(self.app, self.config)
        self.assertEqual(Path(self.config.shared_docs_root), self.source)
        self.assertEqual((self.snapshot / "lock.json").read_bytes(), original_lock)

    def test_missing_lock_does_not_fall_back_to_upstream(self):
        (self.snapshot / "lock.json").unlink()
        with self.assertRaises(ConfigError):
            initialise(self.app, self.config)

    def test_update_removes_retired_fragments(self):
        self.fragment.rename(self.source / "replacement.rst.inc")
        self.update_snapshot()
        self.assertFalse((self.snapshot / "concept.rst.inc").exists())
        initialise(self.app, self.config)

    def test_windows_line_endings_preserve_the_content_revision(self):
        (self.snapshot / "concept.rst.inc").write_bytes(b"Original explanation.\r\n")
        initialise(self.app, self.config)


if __name__ == "__main__":
    unittest.main()
