"""Layout invariants that do not depend on documentation examples or Sphinx."""

import copy
import re
from typing import Any
from xml.etree import ElementTree as ET

import pytest

from hpcflow.sdk.diagram_layout import layout_positions
from hpcflow.sdk.diagrams import reduce_dependencies, render_svg

NS = {"s": "http://www.w3.org/2000/svg"}


def test_dependency_reduction_preserves_distinct_element_relationships() -> None:
    edges = [[0, 0, 1, 0], [1, 0, 2, 0], [0, 0, 2, 0], [0, 1, 2, 0], [0, 0, 2, 1]]
    original = copy.deepcopy(edges)
    assert reduce_dependencies(edges) == [
        (0, 0, 1, 0),
        (0, 0, 2, 1),
        (0, 1, 2, 0),
        (1, 0, 2, 0),
    ]
    assert edges == original
    with pytest.raises(ValueError, match="acyclic"):
        reduce_dependencies([[0, 0, 1, 0], [1, 0, 0, 0]])


def test_automatic_placement_moves_complete_rows_and_respects_manual_locks() -> None:
    tasks = [
        {"name": name, "elements": count}
        for name, count in (
            ("source", 1),
            ("independent", 3),
            ("target", 2),
        )
    ]
    edges = [[0, 0, 2, 0], [0, 0, 2, 1]]
    original = copy.deepcopy(tasks)
    locked = layout_positions(tasks, edges, {"independent": 0})
    automatic = layout_positions(tasks, edges, {})
    shifts = [automatic[1, i][0] - locked[1, i][0] for i in range(3)]
    assert shifts[0] != 0 and shifts == [shifts[0]] * 3
    assert all(abs(automatic[1, i][0] - automatic[0, 0][0]) >= 18 for i in range(3))
    assert automatic == layout_positions(tasks, edges, {})
    assert tasks == original


def test_nested_loop_regions_include_return_strokes_and_have_separate_captions() -> None:
    graph: dict[str, Any] = {
        "title": "Nested loops",
        "tasks": [
            {"name": name, "elements": count}
            for name, count in (("a", 2), ("b", 3), ("c", 1))
        ],
        "edges": [],
        "loops": [
            {"name": "outer", "tasks": [0, 1, 2], "iterations": 4},
            {"name": "inner", "tasks": [0, 1], "iterations": 3},
        ],
    }
    svg = ET.fromstring(render_svg(graph))
    nodes = svg.findall('.//s:rect[@class="node"]', NS)
    for loop in graph["loops"]:
        region = svg.find(
            f'.//s:rect[@class="loop-region"][@data-loop="{loop["name"]}"]', NS
        )
        assert region is not None
        members = [
            node for node in nodes if int(node.attrib["data-task"]) in loop["tasks"]
        ]
        left = min(float(node.attrib["x"]) - 1 for node in members)
        right = max(float(node.attrib["x"]) + 29 for node in members)
        x, y = float(region.attrib["x"]), float(region.attrib["y"])
        x2, y2 = x + float(region.attrib["width"]), y + float(region.attrib["height"])
        for arrow in svg.findall('.//s:path[@class="loop"]', NS):
            _, exit_y, lane_x, entry_y, entry_x = map(
                float, re.findall(r"-?\d+(?:\.\d+)?", arrow.attrib["d"])
            )
            if max(y, entry_y) <= min(y2, exit_y):
                right = max(right, lane_x + 2.5)
            if y <= entry_y <= y2:
                right = max(right, entry_x + 6 * 0.9 * 2.8)
        assert left - x >= 18
        assert left - x == pytest.approx(x2 - right)
    captions = sorted(
        (float(group[0].attrib["y"]) - 16, float(group[1].attrib["y"]) + 4)
        for group in svg.findall('.//s:g[@class="loop-label"]', NS)
    )
    assert captions[0][1] < captions[1][0]


def test_schema_links_cover_titles_and_schematic_elements_are_outside_task_blocks() -> (
    None
):
    graph = {
        "title": "Linked task",
        "tasks": [{"name": "task", "schema": "schema", "elements": 1}],
        "edges": [],
        "loops": [],
    }
    svg = ET.fromstring(render_svg(graph, task_links={"schema": "schema.html"}))
    link = svg.find('.//s:a[@class="task-link"]', NS)
    assert link is not None and link.attrib["href"] == "schema.html"
    assert len(link) == 1 and link[0].attrib["class"] == "name"
    block = svg.find('.//s:g[@class="diagram-task"]', NS)
    assert block is not None
    assert block.find('.//s:rect[@class="node"]', NS) is None
    assert block.find('.//s:rect[@role="button"]', NS) is not None


def test_larger_abbreviated_rows_show_more_elements_without_inventing_links() -> None:
    graph = {
        "title": "Large and small rows",
        "loops": [],
        "tasks": [{"name": "large", "elements": 100}, {"name": "small", "elements": 10}],
        "edges": [[0, 0, 1, 0], [0, 50, 1, 0], [0, 99, 1, 9]],
    }
    svg = ET.fromstring(render_svg(graph))
    nodes = svg.findall('.//s:rect[@class="node"]', NS)
    for row, expected in ((0, 4), (1, 3)):
        markers = [node for node in nodes if node.attrib["data-task"] == str(row)]
        assert len(markers) == expected
        markers.sort(key=lambda node: int(node.attrib["data-element"]))
        ellipsis = svg.find(f'.//s:g[@class="ellipsis"][@data-task="{row}"]', NS)
        assert ellipsis is not None
        middle_dot = ellipsis[1]
        gap_centre = (
            float(markers[-2].attrib["x"]) + float(markers[-1].attrib["x"])
        ) / 2 + 14
        assert float(middle_dot.attrib["cx"]) == pytest.approx(gap_centre)
    edges = svg.findall('.//s:path[@class="edge"]', NS)
    assert {edge.attrib["data-source"] for edge in edges} == {"0:0", "0:99"}
    assert all(text.text != "Defined inputs" for text in svg.findall(".//s:text", NS))


def test_element_column_spacing_is_consistent_across_row_sizes() -> None:
    counts = [1, 2, 3, 4, 5, 6, 10, 100]
    tasks = [{"name": f"row_{count}", "elements": count} for count in counts]
    positions = layout_positions(tasks, [], {})
    for row, count in enumerate(counts):
        xs = sorted(x for (ti, _), (x, _) in positions.items() if ti == row)
        assert (xs[0] + xs[-1]) / 2 == pytest.approx(591)
        gaps = [right - left for left, right in zip(xs, xs[1:])]
        if count > 6:
            assert gaps[-1] == pytest.approx(80)  # One omitted-range column.
            gaps = gaps[:-1]
        assert all(gap == pytest.approx(40) for gap in gaps)
