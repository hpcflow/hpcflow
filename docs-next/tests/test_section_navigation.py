"""Section ordering stays consistent on unchanged pages after incremental builds."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]


class SectionNavigationTests(unittest.TestCase):
    def test_incremental_build_refreshes_untouched_page_sidebars(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            source = directory / "source"
            source.mkdir()
            output = directory / "html"
            (source / "conf.py").write_text(
                f"import sys\nsys.path.insert(0, {str(ROOT)!r})\n"
                "project = 'Navigation test'\nextensions = ['section_navigation']\n"
                "html_theme = 'furo'\n"
                f"templates_path = [{str(ROOT / '_templates')!r}]\n"
                "html_context = {'sections': [('user-guide/index', 'User guide')]}\n",
                encoding="utf-8",
            )

            def page(name, title, children=()):
                path = source / f"{name}.rst"
                path.parent.mkdir(parents=True, exist_ok=True)
                text = f"{title}\n{'=' * len(title)}\n\n"
                if children:
                    text += ".. toctree::\n\n" + "".join(
                        f"   {child}\n" for child in children
                    )
                path.write_text(text, encoding="utf-8")
                return path

            page("index", "Home", ["user-guide/index"])
            page(
                "user-guide/index",
                "User guide",
                ["first-run", "features/index", "results"],
            )
            page("user-guide/first-run", "First run")
            page("user-guide/results", "Results")
            page("user-guide/features/index", "Features", ["tasks", "parameters"])
            page("user-guide/features/tasks", "Tasks")
            page("user-guide/features/parameters", "Parameters")

            def build():
                subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "sphinx",
                        "-W",
                        "-q",
                        str(source),
                        str(output),
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )

            def sidebar(name):
                soup = BeautifulSoup(
                    (output / f"{name}.html").read_text(encoding="utf-8"), "html.parser"
                )
                return soup.select_one("nav.sidebar-tree")

            build()
            original = (source / "user-guide/first-run.rst").read_bytes()
            expected_before = ["First run", "Features", "Tasks", "Parameters", "Results"]
            self.assertEqual(
                [
                    a.get_text(strip=True)
                    for a in sidebar("user-guide/first-run").select("a")
                ],
                expected_before,
            )

            changed = [
                page(
                    "user-guide/index",
                    "User guide",
                    ["results", "features/index", "first-run"],
                ),
                page("user-guide/features/index", "Features", ["parameters", "tasks"]),
                page("user-guide/results", "Inspect results"),
            ]
            # Make changed inputs reliably newer even on coarse-timestamp filesystems.
            for path in changed:
                stamp = time.time() + 2
                os.utime(path, (stamp, stamp))
            build()  # Reuse the saved environment and output, exactly as a preview does.
            self.assertEqual((source / "user-guide/first-run.rst").read_bytes(), original)
            expected = ["Inspect results", "Features", "Parameters", "Tasks", "First run"]
            for name in (
                "first-run",
                "results",
                "features/index",
                "features/tasks",
                "features/parameters",
            ):
                nav = sidebar(f"user-guide/{name}")
                self.assertEqual(
                    [a.get_text(strip=True) for a in nav.select("a")], expected
                )
                group = next(
                    a for a in nav.select("a") if a.get_text(strip=True) == "Features"
                ).parent
                self.assertEqual(group.find_all(["input", "label"], recursive=False), [])
            current = sidebar("user-guide/features/tasks").select_one(
                "li.current-page > a"
            )
            self.assertEqual(current.get_text(strip=True), "Tasks")


if __name__ == "__main__":
    unittest.main()
