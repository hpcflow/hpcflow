"""Refresh checked-in teaching examples from the applications' shipped demo bundles."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent
DEMOS = {"hpcflow": "numbers", "matflow": "elasticity"}


def content_hash(path: Path) -> str:
    return hashlib.sha256(path.read_text(encoding="utf-8").encode("utf-8")).hexdigest()


def refresh(repositories: dict[str, Path], root: Path = ROOT) -> None:
    """Copy only shipped files; leave docs-owned teaching edits and expected values."""
    snapshots = {}
    sources = {}
    for app, repository in repositories.items():
        demo = DEMOS[app]
        source = repository / app / "data" / "workflows" / demo
        files = sorted(
            path for path in source.iterdir() if path.suffix in {".yaml", ".py"}
        )
        if not (source / f"{demo}.yaml").is_file() or not any(
            p.suffix == ".py" for p in files
        ):
            raise ValueError(f"Missing shipped {app} demo bundle: {source}")
        sources[app] = files
        snapshots[app] = {
            "repository": f"hpcflow/{app}",
            "commit": subprocess.check_output(
                ["git", "-C", str(repository), "rev-parse", "HEAD"], text=True
            ).strip(),
            "local_changes": bool(
                subprocess.check_output(
                    [
                        "git",
                        "-C",
                        str(repository),
                        "status",
                        "--porcelain",
                        "--",
                        str(source),
                    ],
                    text=True,
                ).strip()
            ),
            "demo": demo,
            "sha256": {path.name: content_hash(path) for path in files},
        }
    for app, files in sources.items():
        destination = root / app / "examples" / DEMOS[app]
        destination.mkdir(parents=True, exist_ok=True)
        for source in files:
            (destination / source.name).write_text(
                source.read_text(encoding="utf-8"), encoding="utf-8", newline="\n"
            )
    (root / "teaching-manifest.json").write_text(
        json.dumps(snapshots, indent=2) + "\n", encoding="utf-8", newline="\n"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hpcflow-repo", type=Path, default=ROOT.parent)
    parser.add_argument(
        "--matflow-repo", type=Path, default=ROOT.parent.parent / "matflow"
    )
    args = parser.parse_args()
    refresh(
        {"hpcflow": args.hpcflow_repo.resolve(), "matflow": args.matflow_repo.resolve()}
    )
