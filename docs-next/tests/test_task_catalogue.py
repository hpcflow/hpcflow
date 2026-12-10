"""Keep authored production examples aligned with their pinned schemas."""

import hashlib
import json
from pathlib import Path
import unittest

from ruamel.yaml import YAML

TASKS = Path(__file__).resolve().parents[1] / "matflow/tasks"


class TaskCatalogueTests(unittest.TestCase):
    def test_production_snapshot_matches_manifest(self):
        sources = TASKS / "_sources"
        manifest = json.loads((sources / "manifest.json").read_text(encoding="utf-8"))
        self.assertFalse(manifest["sources_have_local_changes"])
        self.assertRegex(manifest["commit"], r"^[0-9a-f]{40}$")
        for name, expected in manifest["sha256"].items():
            with self.subTest(source=name):
                content = (sources / name).read_text(encoding="utf-8").encode("utf-8")
                self.assertEqual(hashlib.sha256(content).hexdigest(), expected)
        for name, expected in manifest["example_sha256"].items():
            with self.subTest(example=name):
                content = (TASKS / name).read_text(encoding="utf-8").encode("utf-8")
                self.assertEqual(hashlib.sha256(content).hexdigest(), expected)

    def test_input_panels_cover_each_schema_input_and_use_its_default(self):
        yaml = YAML(typ="safe")
        for panel in (TASKS / "_sources").glob("inputs-*.rst.inc"):
            identifier = panel.name.removeprefix("inputs-").removesuffix(".rst.inc")
            schema = yaml.load(
                (panel.parent / f"{identifier}.yaml").read_text(encoding="utf-8")
            )
            text = panel.read_text(encoding="utf-8")
            names = [
                line.split(" — ")[0].split(":: ")[1]
                for line in text.splitlines()
                if line.startswith(".. dropdown::")
            ]
            self.assertEqual(names, [entry["parameter"] for entry in schema["inputs"]])
            for entry, block in zip(schema["inputs"], text.split(".. dropdown::")[1:]):
                with self.subTest(schema=identifier, parameter=entry["parameter"]):
                    self.assertIn("**Type:**", block)
                    if "default_value" not in entry:
                        self.assertIn("**Required:**", block)
                    else:
                        value = entry["default_value"]
                        expected = (
                            "null"
                            if value is None
                            else (
                                str(value).lower()
                                if isinstance(value, bool)
                                else str(value)
                            )
                        )
                        self.assertIn(f"**Task default:** ``{expected}``", block)

    def test_complete_examples_supply_the_selected_schema_inputs(self):
        yaml = YAML(typ="safe")
        groups = {
            "generate_volume_element_from_voronoi": "volume-voronoi-*.yaml",
            "generate_volume_element_from_statistics": "volume-statistics-*.yaml",
            "sample_texture_random_mtex": "texture-random-*.yaml",
        }
        for identifier, pattern in groups.items():
            schema = yaml.load(
                (TASKS / "_sources" / f"{identifier}.yaml").read_text(encoding="utf-8")
            )
            names = {entry["parameter"] for entry in schema["inputs"]}
            required = {
                entry["parameter"]
                for entry in schema["inputs"]
                if "default_value" not in entry
            }
            examples = list((TASKS / "examples").glob(pattern))
            self.assertGreaterEqual(len(examples), 2)
            for example in examples:
                with self.subTest(example=example.name):
                    workflow = yaml.load(example.read_text(encoding="utf-8"))
                    self.assertTrue(workflow["name"])
                    self.assertEqual(len(workflow["tasks"]), 1)
                    task = workflow["tasks"][0]
                    self.assertEqual(task["schema"], identifier)
                    # A parameter constructor supplies its base parameter, e.g.
                    # microstructure_seeds::from_random supplies microstructure_seeds.
                    supplied = {key.split("::", 1)[0] for key in task["inputs"]}
                    self.assertLessEqual(required, supplied)
                    self.assertLessEqual(supplied, names)


if __name__ == "__main__":
    unittest.main()
