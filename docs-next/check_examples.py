"""Exercise the documented CLI and first-task edits; this is a maintainer check."""

import argparse
from contextlib import ExitStack
import copy
import importlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from ruamel.yaml import YAML

from sync_teaching_examples import content_hash

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app", choices=("hpcflow", "matflow", "all"), default="all")
    args = parser.parse_args()
    for app, example in (("hpcflow", "numbers"), ("matflow", "elasticity")):
        if args.app not in (app, "all"):
            continue
        with tempfile.TemporaryDirectory(
            prefix=f"{app}-docs-"
        ) as temporary, ExitStack() as cleanup:
            directory = Path(temporary)
            environment = os.environ.copy()
            environment[f"{app.upper()}_CONFIG_DIR"] = str(directory / "config")
            environment["COLUMNS"] = "160"
            environment["NO_COLOR"] = "1"
            module = importlib.import_module("hpcflow.app" if app == "hpcflow" else app)
            application = module.app

            def close_application():
                application.unload_config()
                handler = application.log.file_handler
                application.log.remove_file_handler()
                if handler is not None:
                    handler.close()

            cleanup.callback(close_application)
            # Keep test registrations, runtime files and caches private as well as config.
            application._user_data_dir = directory / "user-data"
            application._user_cache_dir = directory / "cache"
            application._user_runtime_dir = directory / "runtime"
            application._user_data_hostname_dir = None
            launcher = directory / "check_cli.py"
            launcher.write_text(
                f"from pathlib import Path\nfrom {app}.cli import cli\n"
                f"from {'hpcflow.app' if app == 'hpcflow' else app} import app\n"
                f"app._user_data_dir = Path({str(directory / 'user-data')!r})\n"
                f"app._user_cache_dir = Path({str(directory / 'cache')!r})\n"
                f"app._user_runtime_dir = Path({str(directory / 'runtime')!r})\ncli()\n",
                encoding="utf-8",
                newline="\n",
            )

            def command(*arguments):
                result = subprocess.run(
                    [sys.executable, str(launcher), *arguments],
                    cwd=directory,
                    env=environment,
                    text=True,
                    capture_output=True,
                    timeout=120,
                )
                if result.returncode:
                    raise RuntimeError(
                        f"{app} {' '.join(arguments)}\n{result.stdout}\n{result.stderr}"
                    )
                return result.stdout

            command("env", "setup", "python")
            command("env", "check", "python")
            command("demo-workflow", "copy", example, ".")
            snapshot = ROOT / app / "examples" / example
            manifest = json.loads((ROOT / "teaching-manifest.json").read_text())[app]
            for filename, expected in manifest["sha256"].items():
                if content_hash(directory / example / filename) != expected:
                    raise AssertionError(
                        f"Installed demo differs from documented snapshot: {filename}"
                    )
            yaml = YAML()
            template_path = directory / example / f"{example}.yaml"
            original = yaml.load(template_path.read_text())
            spec = json.loads((snapshot / "example.json").read_text())
            application.load_config(config_dir=directory / "config")
            for mode in ("single", "paired", "combined"):
                data = copy.deepcopy(original)
                if mode != "single":
                    # Apply exactly the first-task replacement displayed by the guide.
                    data["tasks"][0] = yaml.load((snapshot / f"{mode}.yaml").read_text())[
                        0
                    ]
                with template_path.open("w", encoding="utf-8", newline="\n") as stream:
                    yaml.dump(data, stream)
                command("go", example, "--name", f"docs-{mode}", "--wait")
                output = command("show", "-1", "--outputs")
                if "<unset>" in output or spec["output"] not in output:
                    raise AssertionError(output)
                workflow = application.Workflow(
                    application._resolve_workflow_reference("-1", "id")
                )
                expected_values = spec["expected"][mode]
                assert all(
                    len(task.elements) == len(expected_values) for task in workflow.tasks
                )
                actual = [
                    element.get(f"outputs.{spec['output']}", raise_on_unset=True)
                    for element in workflow.tasks[-1].elements
                ]
                assert all(
                    math.isclose(value, expected, rel_tol=1e-10, abs_tol=1e-10)
                    for value, expected in zip(sorted(actual), sorted(expected_values))
                )
                print(
                    f"{app} {mode}: {len(actual)} elements, {spec['output']} = {actual}"
                )


if __name__ == "__main__":
    main()
