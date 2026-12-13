"""Export shared documentation snapshots and resolve their Sphinx includes."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from docutils import nodes
from docutils.parsers.rst.directives.misc import Include
from sphinx.util.docutils import SphinxDirective
from sphinx.errors import ConfigError

ROOT = Path(__file__).resolve().parent


def digest(files):
    """Hash paths and bytes, independently of platform line endings."""
    value = hashlib.sha256()
    for name, text in sorted(files.items()):
        value.update(name.encode("utf-8") + b"\0" + text.encode("utf-8") + b"\0")
    return value.hexdigest()


def read_sources(root):
    return {
        p.relative_to(root).as_posix(): p.read_text(encoding="utf-8")
        for p in sorted(root.rglob("*.rst.inc"))
    }


def export(source, destination):
    files = read_sources(source)
    if not files:
        raise ValueError(f"No shared fragments in {source}")
    destination.mkdir(parents=True, exist_ok=True)
    for name, text in files.items():
        path = destination / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    for path in destination.rglob("*.rst.inc"):
        if path.relative_to(destination).as_posix() not in files:
            path.unlink()
    lock = {
        "format": 1,
        "source": "hpcflow/docs-next/shared",
        "content_revision": digest(files),
        "files": sorted(files),
    }
    (destination / "lock.json").write_text(
        json.dumps(lock, indent=2) + "\n", encoding="utf-8"
    )
    print(f"Exported {len(files)} fragments, content revision {lock['content_revision']}")


def initialise(app, config):
    override = os.environ.get("HPCFLOW_DOCS_SHARED_ROOT")
    if override:
        root = Path(override).resolve()
    elif config.shared_docs_snapshot:
        root = Path(app.srcdir) / config.shared_docs_snapshot
        lock_path = root / "lock.json"
        if not lock_path.is_file():
            raise ConfigError(f"Missing pinned shared documentation: {lock_path}")
        lock = json.loads(lock_path.read_text(encoding="utf-8"))
        files = read_sources(root)
        if (
            lock["format"] != 1
            or digest(files) != lock["content_revision"]
            or sorted(files) != lock["files"]
        ):
            raise ConfigError(
                "MatFlow shared documentation differs from its lock; re-export with shared_docs.py"
            )
    else:
        root = ROOT / "shared"
    if not read_sources(root):
        raise ConfigError(f"No shared documentation fragments in {root}")
    config.shared_docs_root = str(root)


class SharedInclude(Include):
    """Use standard include semantics with a configurable shared source root."""

    def run(self):
        root = Path(self.state.document.settings.env.config.shared_docs_root).resolve()
        path = (root / self.arguments[0]).resolve()
        if not path.is_relative_to(root):
            raise self.error("Shared includes must stay inside the shared source root.")
        self.arguments[0] = str(path)
        return super().run()


class StaticSVG(SphinxDirective):
    """Embed a shared SVG inline so it inherits the documentation theme."""

    required_arguments = 1

    def run(self):
        root = (ROOT / "_static").resolve()
        path = (root / self.arguments[0]).resolve()
        if path.suffix != ".svg" or not path.is_relative_to(root):
            raise self.error("Static SVGs must be SVG files inside docs-next/_static.")
        self.env.note_dependency(str(path))
        return [nodes.raw("", path.read_text(encoding="utf-8"), format="html")]


def setup(app):
    app.add_config_value("shared_docs_root", "", "env", types=[str])
    app.add_config_value("shared_docs_snapshot", "", "env", types=[str])
    app.add_directive("shared-include", SharedInclude)
    app.add_directive("static-svg", StaticSVG)
    app.connect("config-inited", initialise)
    app.connect("builder-inited", prepare_downloads)
    return {"parallel_read_safe": True, "parallel_write_safe": True}


def prepare_downloads(app):
    """Package the shipped demo snapshot, with its directory, without a runner."""
    manifest = json.loads((ROOT / "teaching-manifest.json").read_text(encoding="utf-8"))
    examples = Path(app.srcdir) / "examples"
    for spec in manifest.values():
        directory = examples / spec["demo"]
        if not directory.is_dir():
            continue
        with ZipFile(directory.with_suffix(".zip"), "w", ZIP_DEFLATED) as archive:
            for filename, expected_hash in spec["sha256"].items():
                path = directory / filename
                content = path.read_text(encoding="utf-8").encode("utf-8")
                if hashlib.sha256(content).hexdigest() != expected_hash:
                    raise ConfigError(
                        f"Demo snapshot changed: {path}. Refresh from its source repository."
                    )
                archive.writestr(f"{directory.name}/{filename}", content)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Update MatFlow's pinned shared prose snapshot."
    )
    parser.add_argument("--source", type=Path, default=ROOT / "shared")
    parser.add_argument("--destination", type=Path, default=ROOT / "matflow/_shared")
    args = parser.parse_args()
    export(args.source.resolve(), args.destination.resolve())
