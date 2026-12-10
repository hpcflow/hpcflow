"""Build all prototype sites; optionally refresh curated source snapshots."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
# Only repository snapshots live here. Themes and explanations are authored RST.
WORKFLOWS = {
    "hpcflow": ["workflow_1"],
    "matflow": [
        "generate_volume_element_from_statistics",
        "sample_texture_random",
        "tension_DAMASK_Al",
        "subset_simulation_toy_model",
        "subset_simulation_DAMASK_Mg_DA",
        "modify_volume_element_grid_size",
        "sample_texture_model_ODF",
        "sample_texture_CTF_file",
        "read_tensile_test_CSV",
        "lm_fit_toy_model",
        "fit_single_crystal_parameters",
        "generate_ROM_training_data",
        "grain_growth_random_voronoi",
    ],
}


def page(title, text):
    return f"{title}\n{'=' * len(title)}\n\n{text.strip()}\n"


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def write_workflow_provenance(app, stem, commit, has_local_changes):
    """Keep refreshable source facts separate from authored gallery explanations."""
    url = (
        f"https://github.com/hpcflow/{app}/blob/{commit}/{app}/data/workflows/{stem}.yaml"
    )
    state = (
        "The recorded source checkout had local data changes; the download may differ from the upstream commit."
        if has_local_changes
        else "No local data changes were recorded when this snapshot was refreshed."
    )
    write(
        ROOT / app / "workflows" / "_sources" / f"{stem}.rst.inc",
        f"""
:download:`Download YAML <../examples/{stem}.yaml>` | `Upstream source <{url}>`_

Snapshot commit: ``{commit}``. {state}
A gallery snapshot is not a claim of a successful solver run. Installed releases
may have different demo contents or task-schema requirements.
""".lstrip(),
    )


def refresh(repos):
    from ruamel.yaml import YAML

    # Validate every requested input before updating any snapshots.
    yaml = YAML(typ="safe")
    for app, repo in repos.items():
        for stem in WORKFLOWS[app]:
            source = repo / app / "data/workflows" / f"{stem}.yaml"
            data = yaml.load(source.read_text(encoding="utf-8"))
            if not isinstance(data, dict) or not data.get("tasks"):
                raise ValueError(f"No tasks in {source}")
        for component in ("parameters", "task_schemas", "environments", "command_files"):
            source = repo / app / "data/template_components" / f"{component}.yaml"
            if not source.is_file():
                raise FileNotFoundError(source)
    manifest = {}
    for app, repo in repos.items():
        git = ["git", "-c", f"safe.directory={repo.as_posix()}", "-C", str(repo)]
        commit = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
        status = subprocess.check_output(
            [*git, "status", "--porcelain", "--", f"{app}/data"],
            text=True,
        ).strip()
        manifest[app] = {
            "commit": commit,
            "data_has_local_changes": bool(status),
            "sha256": {},
            "normalized_sha256": {},
        }
        for stem in WORKFLOWS[app]:
            source = repo / app / "data/workflows" / f"{stem}.yaml"
            raw = source.read_bytes()
            manifest[app]["sha256"][str(source.relative_to(repo)).replace("\\", "/")] = (
                hashlib.sha256(raw).hexdigest()
            )
            manifest[app]["normalized_sha256"][source.relative_to(repo).as_posix()] = (
                hashlib.sha256(
                    source.read_text(encoding="utf-8").encode("utf-8")
                ).hexdigest()
            )
            dest = ROOT / app / "examples" / source.name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, dest)
            write_workflow_provenance(app, stem, commit, bool(status))
        components = []
        for component, label in [
            ("parameters", "Parameters"),
            ("task_schemas", "Task schemas"),
            ("environments", "Environments"),
            ("command_files", "Command files"),
        ]:
            source = repo / app / "data/template_components" / f"{component}.yaml"
            entries = yaml.load(source.read_text(encoding="utf-8"))
            components.append(
                f"* **{label}**: {len(entries)} source definitions. "
                f"`Browse {label.lower()} YAML <https://github.com/hpcflow/{app}/blob/{commit}/{app}/data/template_components/{component}.yaml>`_"
            )
        write(
            ROOT / app / "reference/catalogue.rst",
            page(
                "Built-in component sources",
                f"""
Component definitions are the source of truth for the schemas, executable labels
and parameter types used by a template. These counts include internal definitions;
they are not a count of supported public workflows.

{chr(10).join(components)}

Snapshot revision: ``{commit}``.
Counts reflect the local checkout when refreshed, including local changes.
The source links show the recorded upstream commit. See ``source-manifest.json``
in the prototype root for workflow file hashes and local-change indicators.

Scripts live in the `application scripts directory <https://github.com/hpcflow/{app}/tree/{commit}/{app}/data/scripts>`_.
For generated parameter constructors and input/output relationships, follow the
current reference links in :doc:`index` until those pages are migrated.
""",
            ),
        )
    write(ROOT / "source-manifest.json", json.dumps(manifest, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Refresh gallery and component metadata from both checkouts",
    )
    parser.add_argument("--hpcflow-repo", type=Path, default=ROOT.parent)
    parser.add_argument(
        "--matflow-repo", type=Path, default=ROOT.parent.parent / "matflow"
    )
    args = parser.parse_args()
    if args.refresh:
        refresh(
            {
                "hpcflow": args.hpcflow_repo.resolve(),
                "matflow": args.matflow_repo.resolve(),
            }
        )
    from workflow_diagrams import prepare_diagrams

    prepare_diagrams()
    for site in ("hpcflow", "matflow", "matflow-landing"):
        subprocess.run(
            [
                sys.executable,
                "-m",
                "sphinx",
                "-b",
                "html",
                "-n",
                "-W",
                "--keep-going",
                str(ROOT / site),
                str(ROOT / "_build" / site),
            ],
            check=True,
        )
    write(
        ROOT / "_build/index.html",
        """<!doctype html>
<html lang="en"><meta charset="utf-8"><title>Documentation prototypes</title>
<main><h1>Documentation prototypes</h1><ul>
<li><a href="hpcflow/index.html">hpcflow documentation</a></li>
<li><a href="matflow/index.html">MatFlow documentation</a></li>
<li><a href="matflow-landing/index.html">MatFlow landing page</a></li>
</ul></main></html>""",
    )
    from check_links import check

    check(ROOT / "_build")
    print(f"Preview: {ROOT / '_build/index.html'}")


if __name__ == "__main__":
    main()
