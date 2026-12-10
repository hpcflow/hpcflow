"""Check element topology, abbreviation and snapshot staleness without the SDK."""

import copy
import json
import re
from pathlib import Path
import sys
import tempfile
import subprocess
from types import SimpleNamespace
import unittest
from xml.etree import ElementTree as ET
from bs4 import BeautifulSoup
from ruamel.yaml import YAML

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from snapshot_workflow_diagrams import extract_graph
from workflow_diagrams import (
    content_hash,
    local_task_inputs,
    prepare_diagrams,
    reduce_dependencies,
    render_svg,
)
from hpcflow.sdk.diagram_layout import layout_positions


class WorkflowDiagramTests(unittest.TestCase):
    def test_damask_subset_snapshot_preserves_expanded_loops_and_inputs(self):
        path = ROOT / "matflow/workflows/_diagrams/subset_simulation_DAMASK_Mg_DA.json"
        graph = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(graph["meta_task_expansion"]["template_tasks"], 11)
        self.assertEqual(graph["meta_task_expansion"]["expanded_tasks"], 19)
        loops = {loop["name"]: loop for loop in graph["loops"]}
        self.assertEqual(loops["sub_chain"]["tasks"], list(range(9, 14)))
        self.assertEqual(loops["markov_chain_state"]["tasks"], list(range(9, 19)))
        self.assertEqual(loops["levels"]["tasks"], list(range(4, 19)))
        self.assertEqual(loops["levels"]["termination_task"], 4)
        self.assertEqual(len(graph["task_inputs"]), 19)
        for row in (1, 15):
            self.assertEqual(dict(graph["task_inputs"][row])["VE_grid_size"], [32] * 3)
        for row in (6, 10):
            self.assertEqual(dict(graph["task_inputs"][row])["VE_grid_size"], [16] * 3)
        ns = {"s": "http://www.w3.org/2000/svg"}
        svg = ET.fromstring(render_svg(graph))
        self.assertEqual(len(svg.findall('.//s:path[@class="loop"]', ns)), 3)
        captions = svg.findall('.//s:g[@class="loop-label"]', ns)
        self.assertEqual(len(captions), 3)
        extents = sorted(
            (float(caption[0].attrib["y"]) - 16, float(caption[1].attrib["y"]) + 4)
            for caption in captions
        )
        self.assertTrue(
            all(
                end < next_start
                for (_, end), (next_start, _) in zip(extents, extents[1:])
            )
        )

    def test_stacked_loop_captions_leave_room_above_the_legend(self):
        graph = {
            "title": "Coincident loop starts",
            "tasks": [{"name": "task", "elements": 1}],
            "edges": [],
            "loops": [
                {"name": f"loop_{i}", "tasks": [0], "iterations": i + 1} for i in range(4)
            ],
        }
        svg = ET.fromstring(render_svg(graph))
        ns = {"s": "http://www.w3.org/2000/svg"}
        caption_bottom = max(
            float(text.attrib["y"]) + 4
            for group in svg.findall('.//s:g[@class="loop-label"]', ns)
            for text in group
        )
        legend = next(
            text
            for text in svg.findall("s:text", ns)
            if (text.text or "").startswith("Squares:")
        )
        self.assertLess(caption_bottom, float(legend.attrib["y"]) - 16)
        self.assertLess(
            float(legend.attrib["y"]), float(svg.attrib["viewBox"].split()[3])
        )

    def test_automatic_layout_shifts_a_whole_blocking_row_and_honours_locks(self):
        tasks = [
            {"name": name, "elements": count}
            for name, count in (("source", 1), ("independent", 3), ("target", 2))
        ]
        edges = [[0, 0, 2, 0], [0, 0, 2, 1]]
        original = copy.deepcopy(tasks)
        locked = layout_positions(tasks, edges, {"independent": 0})
        automatic = layout_positions(tasks, edges, {})
        shifts = [automatic[1, i][0] - locked[1, i][0] for i in range(3)]
        self.assertTrue(all(delta == shifts[0] for delta in shifts))
        self.assertNotEqual(shifts[0], 0)
        self.assertTrue(
            all(abs(automatic[1, i][0] - automatic[0, 0][0]) >= 18 for i in range(3))
        )
        self.assertEqual(tasks, original)
        self.assertEqual(automatic, layout_positions(tasks, edges, {}))

    def test_input_panels_use_local_values_and_sequence_overrides(self):
        path = ROOT / "hpcflow/workflows/_diagrams/numbers-paired.json"
        graph = json.loads(path.read_text(encoding="utf-8"))
        inputs = local_task_inputs(graph)
        first = dict(inputs[0])
        self.assertEqual(first["demo_count"], 3)
        self.assertEqual(first["demo_start (sequence)"]["values"], [0, 10])
        self.assertNotIn("demo_numbers", first)
        inputs[0].append(("escaped", '<script>"&' * 40))
        svg = ET.fromstring(render_svg(graph, task_inputs=inputs))
        ns = {"s": "http://www.w3.org/2000/svg"}
        panel = svg.find('.//s:g[@class="task-inputs"]', ns)
        assert panel is not None
        values = panel.findall('s:text[@class="input-value"]', ns)
        last_title = values[-1].find("s:title", ns)
        assert last_title is not None
        self.assertTrue((last_title.tail or "").endswith("\u2026"))
        self.assertEqual(
            json.loads((last_title.text or "").removeprefix("escaped: ")),
            inputs[0][-1][1],
        )
        self.assertLess(len(last_title.tail or ""), len(last_title.text or ""))

    def test_rom_load_trunk_is_straight_and_centred_between_intermediate_elements(self):
        path = ROOT / "matflow/workflows/_diagrams/generate_ROM_training_data.json"
        graph = json.loads(path.read_text(encoding="utf-8"))
        presentation = json.loads(
            (path.parent / "presentation" / path.name).read_text(encoding="utf-8")
        )
        svg = ET.fromstring(render_svg(graph, presentation))
        ns = {"s": "http://www.w3.org/2000/svg"}
        trunk = svg.find('.//s:path[@class="dependency-trunk"]', ns)
        source = svg.find('.//s:rect[@data-task="0"]', ns)
        assert trunk is not None and source is not None
        self.assertRegex(trunk.attrib["d"], r"^M [\d.]+,[\d.]+ V [\d.]+$")
        self.assertAlmostEqual(
            float(trunk.attrib["data-lane"]), float(source.attrib["x"]) + 14
        )
        blocked = {
            "title": "Blocked corridor",
            "tasks": [{"name": str(i), "elements": 1} for i in range(3)],
            "edges": [[0, 0, 2, 0]],
            "loops": [],
        }
        with self.assertRaisesRegex(ValueError, "intersects an intermediate element"):
            render_svg(
                blocked,
                {"long_connection_routes": {"0": "centre"}, "task_x_offsets": {"1": 0}},
            )

    def test_rom_training_graph_records_shape_only_inputs_and_pairing(self):
        path = ROOT / "matflow/workflows/_diagrams/generate_ROM_training_data.json"
        graph = json.loads(path.read_text(encoding="utf-8"))
        scenario = graph["planning_assumptions"]
        self.assertEqual(
            scenario["variables"],
            {"num_load_cases": "3", "num_microstructures_per_load_case": "2"},
        )
        self.assertEqual((scenario["rows"], scenario["columns"]), (6, 4))
        self.assertIn("not posterior samples", scenario["values"])
        edges = {tuple(edge) for edge in graph["edges"]}
        self.assertEqual(
            edges,
            {(0, 0, 3, i) for i in range(6)}
            | {(1, i, 2, i) for i in range(6)}
            | {(2, i, 3, i) for i in range(6)},
        )
        svg = ET.fromstring(render_svg(graph))
        ns = {"s": "http://www.w3.org/2000/svg"}
        self.assertEqual(len(svg.findall('.//s:path[@class="dependency-trunk"]', ns)), 1)
        self.assertEqual(len(svg.findall('.//s:circle[@class="junction"]', ns)), 1)

    def test_long_fanout_has_one_trunk_and_preserves_each_real_destination(self):
        graph = {
            "title": "Shared input",
            "tasks": [
                {"name": "source", "elements": 1},
                {"name": "independent", "elements": 1},
                {"name": "simulations", "elements": 4},
            ],
            "edges": [[0, 0, 2, i] for i in range(4)],
            "loops": [],
        }
        original = copy.deepcopy(graph)
        svg = ET.fromstring(render_svg(graph))
        ns = {"s": "http://www.w3.org/2000/svg"}
        self.assertEqual(len(svg.findall('.//s:path[@class="dependency-trunk"]', ns)), 1)
        self.assertEqual(len(svg.findall('.//s:circle[@class="junction"]', ns)), 1)
        branches = svg.findall('.//s:path[@class="edge"]', ns)
        self.assertEqual({edge.attrib["data-source"] for edge in branches}, {"0:0"})
        self.assertEqual(
            {edge.attrib["data-target"] for edge in branches},
            {f"2:{i}" for i in range(4)},
        )
        self.assertEqual(graph, original)

    def test_distinct_sources_are_not_bundled_into_a_shared_source(self):
        graph = {
            "title": "Separate inputs",
            "tasks": [
                {"name": "source", "elements": 2},
                {"name": "independent", "elements": 1},
                {"name": "target", "elements": 2},
            ],
            "edges": [[0, 0, 2, 0], [0, 1, 2, 1]],
            "loops": [],
        }
        svg = ET.fromstring(render_svg(graph))
        ns = {"s": "http://www.w3.org/2000/svg"}
        self.assertEqual(svg.findall('.//s:path[@class="dependency-trunk"]', ns), [])
        self.assertEqual(svg.findall('.//s:circle[@class="junction"]', ns), [])
        lines = svg.findall('.//s:path[@class="edge"]', ns)
        self.assertEqual(
            {(line.attrib["data-source"], line.attrib["data-target"]) for line in lines},
            {("0:0", "2:0"), ("0:1", "2:1")},
        )

    def test_crystal_fitting_uses_one_geometry_trunk_and_a_separate_data_lane(self):
        path = ROOT / "matflow/workflows/_diagrams/fit_single_crystal_parameters.json"
        graph = json.loads(path.read_text(encoding="utf-8"))
        presentation = json.loads(
            (path.parent / "presentation" / path.name).read_text(encoding="utf-8")
        )
        svg = ET.fromstring(render_svg(graph, presentation))
        ns = {"s": "http://www.w3.org/2000/svg"}
        geometry = svg.findall('.//s:g[@data-source-task="1"][@data-target-task="3"]', ns)
        self.assertEqual(len(geometry), 1)
        self.assertEqual(
            len(geometry[0].findall('s:path[@class="dependency-trunk"]', ns)), 1
        )
        self.assertEqual(len(geometry[0].findall('s:path[@class="edge"]', ns)), 4)
        data = svg.findall('.//s:g[@data-source-task="2"][@data-target-task="4"]', ns)
        self.assertEqual(len(data), 1)
        trunk = geometry[0].find("s:path[@data-lane]", ns)
        data_path = data[0].find("s:path[@data-lane]", ns)
        assert trunk is not None and data_path is not None
        self.assertLess(
            float(data_path.attrib["data-lane"]), float(trunk.attrib["data-lane"])
        )
        node = svg.find('.//s:rect[@class="node"][@data-task="2"]', ns)
        assert node is not None
        source_x = float(node.attrib["x"]) + 14
        simulation_nodes = svg.findall('.//s:rect[@class="node"][@data-task="3"]', ns)
        self.assertLess(source_x, min(float(n.attrib["x"]) for n in simulation_nodes))
        self.assertEqual(float(data_path.attrib["data-lane"]), source_x)
        source_y = float(node.attrib["y"]) + 29
        self.assertTrue(data_path.attrib["d"].startswith(f"M {source_x},{source_y:g} V "))

    def test_task_offset_moves_all_elements_and_rejects_invalid_positions(self):
        path = ROOT / "matflow/workflows/_diagrams/fit_single_crystal_parameters.json"
        graph = json.loads(path.read_text(encoding="utf-8"))
        ns = {"s": "http://www.w3.org/2000/svg"}
        locked = {task["name"]: 0 for task in graph["tasks"]}
        original = ET.fromstring(render_svg(graph, {"task_x_offsets": locked}))
        shifted = ET.fromstring(
            render_svg(
                graph, {"task_x_offsets": {**locked, "simulate_VE_loading_damask": -50}}
            )
        )
        for before, after in zip(
            original.findall('.//s:rect[@class="node"]', ns),
            shifted.findall('.//s:rect[@class="node"]', ns),
            strict=True,
        ):
            delta = -50 if before.attrib["data-task"] == "3" else 0
            self.assertAlmostEqual(
                float(after.attrib["x"]) - float(before.attrib["x"]), delta
            )
            self.assertEqual(before.attrib["data-element"], after.attrib["data-element"])
        for value in (True, "left", float("nan"), -1000):
            with self.subTest(value=value), self.assertRaises(ValueError):
                render_svg(
                    graph, {"task_x_offsets": {"simulate_VE_loading_damask": value}}
                )

    def test_crystal_fitting_graph_uses_matching_convergence_aware_sources(self):
        root = ROOT / "matflow"
        yaml = YAML(typ="safe")
        graph = json.loads(
            (root / "workflows/_diagrams/fit_single_crystal_parameters.json").read_text(
                encoding="utf-8"
            )
        )
        manifest = json.loads((ROOT / "source-manifest.json").read_text(encoding="utf-8"))
        source = "matflow/data/workflows/fit_single_crystal_parameters.yaml"
        self.assertEqual(
            graph["resolver"]["component_commit"],
            manifest["matflow"]["workflow_revisions"][source],
        )
        components = yaml.load(
            (root / "workflows/_diagrams/crystal-fitting-components.yaml").read_text(
                encoding="utf-8"
            )
        )
        fit = next(
            schema
            for schema in components["task_schemas"]
            if schema["objective"] == "fit_single_crystal_parameters"
        )
        outputs = {entry["parameter"] for entry in fit["outputs"]}
        self.assertLessEqual(
            {"is_converged", "best_single_crystal_parameters", "fitting_history"}, outputs
        )
        template = yaml.load(
            (root / "examples/fit_single_crystal_parameters.yaml").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(template["tasks"][-1]["inputs"]["fitting_error_tolerance"], 2e6)
        self.assertNotIn("name", template["loops"][0])
        self.assertEqual(graph["loops"][0]["name"], "loop_1")
        self.assertEqual(graph["loops"][0]["tasks"], [3, 4])
        self.assertEqual(
            graph["external_inputs"]["demo_data_files"], ["surfalex_tensile_test.csv"]
        )

    def test_inline_svg_links_and_ids_work_with_multiple_figures(self):
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "source"
            output = Path(temporary) / "html"
            (source / "workflows/_diagrams").mkdir(parents=True)
            (source / "tasks").mkdir()
            (source / "conf.py").write_text(
                f"import sys\nsys.path.insert(0, {str(ROOT)!r})\n"
                "project='Diagrams'\nextensions=['workflow_diagrams']\n",
                encoding="utf-8",
            )
            (source / "index.rst").write_text(
                "Examples\n========\n\n.. toctree::\n\n   workflows/index\n   tasks/known_schema\n",
                encoding="utf-8",
            )
            (source / "tasks/known_schema.rst").write_text(
                "Known schema\n============\n", encoding="utf-8"
            )
            graph = {
                "format": 1,
                "sources": {},
                "title": "Example",
                "tasks": [
                    {"name": "Custom task name", "schema": "known_schema", "elements": 1},
                    {"name": "missing_schema", "elements": 1},
                ],
                "edges": [[0, 0, 1, 0]],
                "loops": [],
            }
            (source / "workflows/_diagrams/example.json").write_text(
                json.dumps(graph), encoding="utf-8"
            )
            (source / "workflows/index.rst").write_text(
                "Workflow\n========\n\n.. workflow-diagram:: example\n\n   First figure.\n\n"
                ".. workflow-diagram:: example\n\n   Second figure.\n",
                encoding="utf-8",
            )
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "sphinx",
                    "-b",
                    "html",
                    "-n",
                    "-W",
                    str(source),
                    str(output),
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            soup = BeautifulSoup(
                (output / "workflows/index.html").read_text(encoding="utf-8"),
                "html.parser",
            )
            diagrams = soup.select("figure.workflow-diagram > svg")
            self.assertEqual(len(diagrams), 2)
            ids = [tag["id"] for svg in diagrams for tag in svg.select("[id]")]
            self.assertEqual(len(ids), len(set(ids)))
            for svg in diagrams:
                self.assertEqual(svg["role"], "group")
                link = svg.select_one("a.task-link")
                self.assertEqual(link["href"], "../tasks/known_schema.html")
                self.assertEqual(link["tabindex"], "0")
                self.assertIn("Open task schema documentation", link["aria-label"])
                self.assertEqual(
                    [child.name for child in link.find_all(recursive=False)], ["text"]
                )
                missing = svg.select_one("g.diagram-task")
                self.assertFalse(missing.has_attr("href"))
                button = missing.select_one("rect.task-highlight")
                self.assertEqual(button["aria-expanded"], "false")
                self.assertEqual(button["role"], "button")
                self.assertFalse(button.has_attr("rx"))
                self.assertLess(float(button["x"]), 21)
                self.assertIsNotNone(missing.select_one(".inputs-chevron"))
                self.assertNotIn("Defined inputs", missing.get_text())
                self.assertIsNone(missing.select_one(".node"))
                self.assertIn(":focus", svg.find("style").get_text())
                self.assertNotIn("opacity:.14", str(svg))
                self.assertNotIn("fill:#17655c", str(svg))

    def test_standalone_download_links_use_the_download_location(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tasks = root / "hpcflow/tasks"
            tasks.mkdir(parents=True)
            (tasks / "known.rst").write_text("Known\n=====\n", encoding="utf-8")
            path = root / "hpcflow/workflows/_diagrams/example.json"
            path.parent.mkdir(parents=True)
            path.write_text(
                json.dumps(
                    {
                        "format": 1,
                        "sources": {},
                        "title": "Example",
                        "tasks": [{"name": "known", "elements": 1}],
                        "edges": [],
                        "loops": [],
                    }
                ),
                encoding="utf-8",
            )
            prepare_diagrams(root)
            svg = ET.fromstring(path.with_suffix(".svg").read_text(encoding="utf-8"))
            link = svg.find(".//{http://www.w3.org/2000/svg}a")
            self.assertIsNotNone(link)
            assert link is not None
            self.assertEqual(link.attrib["href"], "../../tasks/known.html")

    def test_shortcuts_are_removed_only_when_the_same_elements_have_another_path(self):
        # A0 -> B0 -> C0 makes A0 -> C0 redundant. A1 -> C0 and A0 -> C1
        # have no alternate element path, even though their task pair is the same.
        edges = [[0, 0, 1, 0], [1, 0, 2, 0], [0, 0, 2, 0], [0, 1, 2, 0], [0, 0, 2, 1]]
        original = copy.deepcopy(edges)
        reduced = reduce_dependencies(edges)
        self.assertEqual(
            reduced, [(0, 0, 1, 0), (0, 0, 2, 1), (0, 1, 2, 0), (1, 0, 2, 0)]
        )
        self.assertEqual(edges, original)

    def test_reduction_preserves_reachability_and_precedes_marker_abbreviation(self):
        # The alternate path passes through element 51, which is hidden in the SVG.
        edges = [[0, 0, 1, 50], [1, 50, 2, 0], [0, 0, 2, 0]]
        reduced = reduce_dependencies(edges)
        self.assertEqual(reduced, [(0, 0, 1, 50), (1, 50, 2, 0)])

        def reachable(links):
            pairs = {((st, se), (tt, te)) for st, se, tt, te in links}
            while True:
                expanded = pairs | {
                    (a, c) for a, b in pairs for b2, c in pairs if b == b2
                }
                if expanded == pairs:
                    return pairs
                pairs = expanded

        self.assertEqual(reachable(edges), reachable(reduced))
        with self.assertRaisesRegex(ValueError, "acyclic"):
            reduce_dependencies([[0, 0, 1, 0], [1, 0, 0, 0]])

    def test_necessary_long_links_keep_distinct_routes(self):
        graph = {
            "title": "Independent branches",
            "tasks": [{"name": str(i), "elements": 1} for i in range(4)],
            "edges": [[0, 0, 3, 0], [1, 0, 3, 0], [2, 0, 3, 0]],
            "loops": [],
        }
        svg = ET.fromstring(render_svg(graph))
        ns = {"s": "http://www.w3.org/2000/svg"}
        lanes = [
            edge.attrib["data-lane"] for edge in svg.findall(".//s:path[@data-lane]", ns)
        ]
        self.assertEqual(len(lanes), 2)
        self.assertEqual(len(set(lanes)), 2)
        self.assertEqual(len(svg.findall('.//s:path[@class="edge"]', ns)), 3)

    def test_subset_shortcuts_disappear_and_loop_returns_still_reach_entry_rows(self):
        path = ROOT / "matflow/workflows/_diagrams/subset_simulation_toy_model.json"
        graph = json.loads(path.read_text(encoding="utf-8"))
        annotation = json.loads(
            (path.parent / "presentation" / path.name).read_text(encoding="utf-8")
        )
        svg = ET.fromstring(render_svg(graph, annotation))
        ns = {"s": "http://www.w3.org/2000/svg"}
        long_links = svg.findall(".//s:path[@data-lane]", ns)
        self.assertEqual(long_links, [])
        self.assertEqual(len(svg.findall('.//s:path[@class="edge"]', ns)), 20)
        # Rendering keeps the full resolved dependencies in the downloadable graph.
        self.assertEqual(len(graph["edges"]), 370)
        nodes = {
            (int(node.attrib["data-task"]), int(node.attrib["data-element"])): node
            for node in svg.findall('.//s:rect[@class="node"]', ns)
        }
        returns = svg.findall('.//s:path[@class="loop"]', ns)
        self.assertEqual(len(returns), 2)
        for arrow in returns:
            entry = int(arrow.attrib["data-entry-task"])
            exit_task = int(arrow.attrib["data-exit-task"])
            entry_node = nodes[(entry, graph["tasks"][entry]["elements"] - 1)]
            exit_node = nodes[(exit_task, graph["tasks"][exit_task]["elements"] - 1)]
            route = [
                float(value)
                for value in re.findall(r"-?\d+(?:\.\d+)?", arrow.attrib["d"])
            ]
            self.assertAlmostEqual(route[0], float(exit_node.attrib["x"]) + 28)
            self.assertAlmostEqual(route[-1], float(entry_node.attrib["x"]) + 30)
            self.assertAlmostEqual(route[1], float(exit_node.attrib["y"]) + 14)
            self.assertAlmostEqual(route[-2], float(entry_node.attrib["y"]) + 14)
        text = " ".join(svg.itertext())
        self.assertIn("Direct Monte Carlo sampling", text)
        self.assertIn("sample_direct_MC", text)
        self.assertIn("Stop when finished", text)
        self.assertIn(
            "outputs.is_finished", text
        )  # Exact condition remains in the SVG title.

    def test_unknown_annotation_references_fail_without_changing_graph(self):
        graph = {
            "title": "Example",
            "tasks": [{"name": "sample", "elements": 1}],
            "edges": [],
            "loops": [],
        }
        original = copy.deepcopy(graph)
        with self.assertRaisesRegex(ValueError, "Unknown diagram annotations"):
            render_svg(graph, {"task_labels": {"deleted_task": "Old label"}})
        self.assertEqual(graph, original)

    def test_extraction_uses_real_element_sources_including_nonadjacent_tasks(self):
        upstream = [
            SimpleNamespace(task=SimpleNamespace(index=0), index=i) for i in range(2)
        ]

        def element(sources):
            return SimpleNamespace(
                iterations=[
                    SimpleNamespace(get_element_dependencies=lambda as_objects: sources)
                ]
            )

        workflow = SimpleNamespace(
            tasks=[
                SimpleNamespace(name="sample", elements=[element([]), element([])]),
                SimpleNamespace(name="collate", elements=[element(upstream)]),
                SimpleNamespace(name="reuse original", elements=[element(upstream[:1])]),
            ]
        )
        tasks, edges = extract_graph(workflow)
        self.assertEqual([t["elements"] for t in tasks], [2, 1, 1])
        self.assertEqual(edges, [[0, 0, 1, 0], [0, 0, 2, 0], [0, 1, 1, 0]])

    def test_compression_omits_links_instead_of_connecting_the_wrong_elements(self):
        graph = {
            "title": "A & B",
            "tasks": [
                {"name": "first", "elements": 100},
                {"name": "second", "elements": 1},
            ],
            "edges": [[0, 0, 1, 0], [0, 50, 1, 0], [0, 99, 1, 0]],
            "loops": [],
        }
        svg = ET.fromstring(render_svg(graph))
        ns = {"s": "http://www.w3.org/2000/svg"}
        lines = svg.findall('.//s:path[@class="edge"]', ns)
        self.assertEqual({line.attrib["data-source"] for line in lines}, {"0:0", "0:99"})
        nodes = svg.findall('.//s:rect[@class="node"]', ns)
        self.assertEqual(len(nodes), 5)
        x_positions = [
            node.attrib["x"] for node in nodes if node.attrib["data-task"] == "0"
        ]
        self.assertEqual(len(set(x_positions)), 4)
        ellipsis = svg.find('.//s:g[@class="ellipsis"]', ns)
        self.assertIsNotNone(ellipsis)
        assert ellipsis is not None
        dots = ellipsis.findall("s:circle", ns)
        self.assertEqual(len(dots), 3)
        last_left = next(node for node in nodes if node.attrib["data-element"] == "2")
        last_right = next(node for node in nodes if node.attrib["data-element"] == "99")
        expected_x = (
            float(last_left.attrib["x"]) + float(last_right.attrib["x"])
        ) / 2 + 14
        self.assertAlmostEqual(float(dots[1].attrib["cx"]), expected_x)
        self.assertEqual(
            {float(dot.attrib["cy"]) for dot in dots}, {float(last_left.attrib["y"]) + 14}
        )
        self.assertIn("A &amp; B", render_svg(graph))

    def test_pinned_graphs_have_valid_endpoints_and_expected_element_spaces(self):
        expected = {
            "numbers": [1, 1, 1],
            "numbers-paired": [2, 2, 2],
            "numbers-combined": [4, 4, 4],
            "workflow_1": [1],
            "elasticity": [1, 1],
            "tension_DAMASK_Al": [1, 1, 1],
            "lm_fit_toy_model": [1, 1, 4, 1],
            "fit_single_crystal_parameters": [1, 1, 1, 4, 1],
            "generate_ROM_training_data": [1, 6, 6, 6],
            "subset_simulation_toy_model": [100, 100, 1, 10, 10, 10, 10],
            "subset_simulation_DAMASK_Mg_DA": [100] * 4 + [1] + [10] * 14,
        }
        found = set()
        for app in ("hpcflow", "matflow"):
            for path in (ROOT / app / "workflows/_diagrams").glob("*.json"):
                graph = json.loads(path.read_text(encoding="utf-8"))
                found.add(path.stem)
                counts = [t["elements"] for t in graph["tasks"]]
                self.assertEqual(counts, expected[path.stem])
                for source, digest in graph["sources"].items():
                    self.assertEqual(content_hash(ROOT / source), digest)
                for st, se, tt, te in graph["edges"]:
                    self.assertTrue(0 <= st < len(counts) and 0 <= tt < len(counts))
                    self.assertTrue(0 <= se < counts[st] and 0 <= te < counts[tt])
                svg = ET.fromstring(render_svg(graph))
                ns = {"s": "http://www.w3.org/2000/svg"}
                nodes = svg.findall('.//s:rect[@class="node"]', ns)
                for loop in graph["loops"]:
                    region = svg.find(
                        f'.//s:rect[@class="loop-region"][@data-loop="{loop["name"]}"]',
                        ns,
                    )
                    assert region is not None
                    members = [
                        node
                        for node in nodes
                        if int(node.attrib["data-task"]) in loop["tasks"]
                    ]
                    left = min(float(node.attrib["x"]) - 1 for node in members)
                    right = max(float(node.attrib["x"]) + 29 for node in members)
                    top = min(float(node.attrib["y"]) - 1 for node in members)
                    bottom = max(float(node.attrib["y"]) + 29 for node in members)
                    x, y = float(region.attrib["x"]), float(region.attrib["y"])
                    x2 = x + float(region.attrib["width"])
                    y2 = y + float(region.attrib["height"])
                    for arrow in svg.findall('.//s:path[@class="loop"]', ns):
                        _, exit_y, lane_x, entry_y, entry_x = map(
                            float, re.findall(r"-?\d+(?:\.\d+)?", arrow.attrib["d"])
                        )
                        if max(y, entry_y) <= min(y2, exit_y):
                            right = max(right, lane_x + 2.5)
                        if y <= entry_y <= y2:
                            right = max(right, entry_x + 6 * 0.9 * 2.8)
                    self.assertGreaterEqual(left - x, 18)
                    self.assertAlmostEqual(left - x, x2 - right)
                    self.assertAlmostEqual(top - y, y2 - bottom)
                    self.assertAlmostEqual(left - x, top - y)
        self.assertEqual(found, set(expected))

    def test_source_edits_require_explicit_graph_refresh(self):
        graph = json.loads(
            (ROOT / "hpcflow/workflows/_diagrams/numbers.json").read_text(
                encoding="utf-8"
            )
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "example.yaml"
            source.write_text("tasks: []\n", encoding="utf-8")
            graph = copy.deepcopy(graph)
            graph["sources"] = {"example.yaml": content_hash(source)}
            destination = root / "hpcflow/workflows/_diagrams/numbers.json"
            destination.parent.mkdir(parents=True)
            destination.write_text(json.dumps(graph), encoding="utf-8")
            prepare_diagrams(root)
            self.assertTrue(destination.with_suffix(".svg").is_file())
            source.write_text("tasks: [changed]\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Diagram source changed"):
                prepare_diagrams(root)


if __name__ == "__main__":
    unittest.main()
