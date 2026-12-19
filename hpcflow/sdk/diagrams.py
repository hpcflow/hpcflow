"""Interactive workflow schematics, independent of the workflow engine and Sphinx."""

from __future__ import annotations

from collections import deque
from collections.abc import Sequence
from html import escape
import json
import math
from pathlib import Path
import re
import textwrap
import tempfile
from typing import Any

from hpcflow.sdk.diagram_layout import (
    clear_vertical_route,
    layout_positions,
    visible_elements,
)


def graph_from_workflow(workflow: Any) -> dict[str, Any]:
    """Extract a schematic graph from an hpcflow or downstream-app workflow.

    Read dependency metadata only; no task commands are executed or submitted.
    Each element's first available iteration is used, including dynamically
    created elements when reading an already-running workflow.
    """
    # Keep persistence metadata cached across all element dependency queries.
    # Large JSON workflows otherwise reread their full store for each element.
    with (
        workflow._store.cached_load(),
        workflow._store.cache_ctx(),
        workflow._store.parameters_metadata_cache(),
    ):
        return _graph_from_workflow(workflow)


def _graph_from_workflow(workflow: Any) -> dict[str, Any]:
    tasks = []
    edges: set[tuple[int, int, int, int]] = set()
    task_inputs = []
    for ti, task in enumerate(workflow.tasks):
        item = {"name": task.unique_name, "elements": len(task.elements)}
        schemas = task.template.schemas
        if len(schemas) == 1:
            item["schema"] = schemas[0].name
        tasks.append(item)
        values = []
        for si, element_set in enumerate(task.template.element_sets):
            prefix = f"Set {si+1}: " if len(task.template.element_sets) > 1 else ""
            for inp in element_set.inputs:
                name = inp.normalised_inputs_path
                values.append((prefix + name, inp.value))
            for sequence in element_set.sequences:
                if name := sequence.normalised_inputs_path:
                    values.append(
                        (
                            prefix + name + " (sequence)",
                            {
                                "values": sequence.values,
                                "nesting_order": sequence.nesting_order,
                            },
                        )
                    )
        task_inputs.append(values)
        for ei, element in enumerate(task.elements):
            if not element.iterations:
                continue
            for upstream in element.iterations[0].get_element_dependencies(
                as_objects=True
            ):
                edges.add((upstream.task.index, upstream.index, ti, ei))
    loops = []
    for loop in workflow.loops:
        item = {
            "name": loop.name,
            "tasks": list(loop.task_indices),
            "iterations": loop.num_iterations,
            "termination_task": loop.template.termination_task.index,
        }
        if loop.template.termination is not None:
            rule, _ = loop.template.termination.to_json_like()
            item["termination"] = json.dumps(rule, default=str)
        loops.append(item)
    return {
        "format": 1,
        "title": workflow.name,
        "tasks": tasks,
        "edges": [list(edge) for edge in sorted(edges)],
        "loops": loops,
        "task_inputs": task_inputs,
        "scope": "first available iteration of each element; loop returns shown symbolically",
    }


def render_workflow(workflow: Any, **options: Any) -> str:
    """Render a workflow as an interactive, self-contained SVG string.

    ``presentation`` and ``task_links`` are optional mappings accepted by
    :func:`render_svg`. This function works with downstream apps such as MatFlow.
    """
    return render_svg(graph_from_workflow(workflow), **options)


def render_template(template: Any, **options: Any) -> str:
    """Plan a parsed workflow template in a temporary JSON store and render it.

    Uses the template's own app, configuration and real inputs. Required files,
    template components and variables must already be available. Normal template
    planning and input evaluation occur, but no task commands are submitted or
    executed. The temporary workflow is removed on success or failure.
    The original template YAML is not copied or reread, so a parsed demo template
    remains usable after its temporary source YAML has been removed.
    """
    # Serialization rebuilds parent/source references rather than carrying
    # persistence pointers into the temporary workflow via deepcopy hooks.
    data, shared = template.to_json_like()
    components = template._app.template_components_from_json_like(shared or {})
    planned = template._app.WorkflowTemplate.from_json_like(data, components)
    with tempfile.TemporaryDirectory(prefix="hpcflow-diagram-") as directory:
        workflow = template._app.Workflow.from_template(
            planned,
            path=Path(directory),
            name="diagram",
            name_add_timestamp=False,
            name_use_dir=False,
            store="json",
            copy_source_file=False,
        )
        graph = graph_from_workflow(workflow)
        graph["title"] = template.name
        return render_svg(graph, **options)


def write_workflow_diagram(workflow: Any, path: str | Path, **options: Any) -> Path:
    """Write a workflow's self-contained SVG to ``path`` and return that path."""
    target = Path(path)
    target.write_text(
        render_workflow(workflow, **options), encoding="utf-8", newline="\n"
    )
    return target


def main() -> None:
    """Generate a diagram from an ordinary workflow template or persisted workflow."""
    import argparse
    from importlib import import_module

    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument(
        "source",
        type=Path,
        help="Workflow template YAML, or a workflow directory with --workflow",
    )
    parser.add_argument(
        "-o", "--output", type=Path, required=True, help="Output self-contained SVG"
    )
    parser.add_argument(
        "--app", default="hpcflow", help="Application package (e.g. hpcflow or matflow)"
    )
    parser.add_argument(
        "--workflow",
        action="store_true",
        help="Read an existing workflow instead of planning a template",
    )
    parser.add_argument(
        "--config-dir", type=Path, help="Application configuration directory"
    )
    parser.add_argument(
        "--presentation", type=Path, help="Optional JSON layout/label overrides"
    )
    args = parser.parse_args()
    module = import_module(args.app)
    app = getattr(module, "app", None)
    if app is None:
        app = import_module(f"{args.app}.app").app
    app.load_config(config_dir=args.config_dir)
    options = (
        {"presentation": json.loads(args.presentation.read_text(encoding="utf-8"))}
        if args.presentation
        else {}
    )
    if args.workflow:
        svg = render_workflow(app.Workflow(args.source), **options)
    else:
        svg = render_template(app.WorkflowTemplate.from_YAML_file(args.source), **options)
    args.output.write_text(svg, encoding="utf-8", newline="\n")
    print(args.output.resolve())


def readable_name(name: str) -> str:
    return name.replace("_", " ").capitalize()


def reduce_dependencies(
    edges: Sequence[Sequence[int]],
) -> list[tuple[int, int, int, int]]:
    """Remove shortcuts implied by other element paths, preserving reachability.

    Work on the full initial element graph before choosing representative markers.
    Task-level reduction could wrongly remove a link between unrelated elements.
    Configured loop returns are separate annotations, not edges in this DAG.
    """
    links = {(st, se, tt, te) for st, se, tt, te in edges}
    successors: dict[tuple[int, int], set[tuple[int, int]]] = {}
    for st, se, tt, te in links:
        successors.setdefault((st, se), set()).add((tt, te))
        successors.setdefault((tt, te), set())
    degree = {node: 0 for node in successors}
    for children in successors.values():
        for child in children:
            degree[child] += 1
    ready = deque(sorted(node for node in successors if degree[node] == 0))
    order = []
    while ready:
        node = ready.popleft()
        order.append(node)
        for child in sorted(successors[node]):
            degree[child] -= 1
            if degree[child] == 0:
                ready.append(child)
    if len(order) != len(successors):
        raise ValueError(
            "Initial element dependencies must be acyclic; loop returns are separate"
        )
    reachable: dict[tuple[int, int], set[tuple[int, int]]] = {}
    for node in reversed(order):
        reachable[node] = set(successors[node])
        for child in successors[node]:
            reachable[node].update(reachable[child])
    return [
        (st, se, tt, te)
        for st, se, tt, te in sorted(links)
        if not any(
            (tt, te) in reachable[other]
            for other in successors[(st, se)]
            if other != (tt, te)
        )
    ]


def render_svg(
    graph: dict[str, Any],
    presentation: dict[str, Any] | None = None,
    *,
    task_links: dict[str, str] | None = None,
    id_prefix: str = "workflow",
    task_inputs: list[list[tuple[str, Any]]] | None = None,
) -> str:
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", id_prefix):
        raise ValueError("Invalid workflow diagram ID prefix")
    tasks, loops = graph["tasks"], graph["loops"]
    if task_inputs is None:
        task_inputs = graph.get("task_inputs")
    edges = reduce_dependencies(graph["edges"])
    presentation = presentation or {}
    for key, known in (
        ("task_labels", {task["name"] for task in tasks}),
        ("task_x_offsets", {task["name"] for task in tasks}),
        ("long_connection_routes", {task["name"] for task in tasks}),
        ("loop_labels", {loop["name"] for loop in loops}),
        (
            "termination_labels",
            {loop["name"] for loop in loops if loop.get("termination")},
        ),
    ):
        unknown = presentation.get(key, {}).keys() - known
        if unknown:
            raise ValueError(f"Unknown diagram annotations in {key}: {sorted(unknown)}")
    if any(
        mode not in ("centre", "gutter")
        for mode in presentation.get("long_connection_routes", {}).values()
    ):
        raise ValueError("Long connection routes must be 'centre' or 'gutter'")
    # All diagrams fill the same page column: a shared canvas width keeps text
    # and element sizes consistent, including workflows without loop captions.
    width = 950
    row_height, top = 128, 76
    bottom = top + row_height * max(0, len(tasks) - 1)
    height = bottom + 128
    task_x_offsets = presentation.get("task_x_offsets", {})
    for name, value in task_x_offsets.items():
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            raise ValueError(f"Task x offset for {name} must be a finite number")
    ordered_loops = sorted(loops, key=lambda loop: len(loop["tasks"]), reverse=True)
    positions = layout_positions(
        tasks, edges, task_x_offsets, top=top, row_height=row_height
    )
    loop_bounds: dict[int, tuple[float, float, float, float]] = {}
    loop_padding: dict[int, int] = {}
    loop_stroke_width, halo_width = 2.8, 5
    loop_lanes: dict[int, float] = {}
    for depth in reversed(range(len(ordered_loops))):
        members = set(ordered_loops[depth]["tasks"])
        points = [point for (row, _), point in positions.items() if row in members]
        if not points:
            continue
        padding = max(
            [18]
            + [
                loop_padding[child] + 8
                for child in loop_padding
                if set(ordered_loops[child]["tasks"]) <= members
            ]
        )
        loop_padding[depth] = padding
        xs, ys = zip(*points)
        loop_lanes[depth] = max(xs) + 14 + padding + 2
        loop_bounds[depth] = (
            min(xs) - 15 - padding,
            min(ys) - 15 - padding,
            max(xs) + 14 + padding,
            max(ys) + 15 + padding,
        )
    # Padding is clear space outside painted content, including the full halo
    # and arrowhead. Parent returns remain visible inside nested loop regions.
    for depth, (left, y1, _, y2) in loop_bounds.items():
        right_ink = max(
            x + 15
            for (row, _), (x, _) in positions.items()
            if row in ordered_loops[depth]["tasks"]
        )
        for other, lane_x in loop_lanes.items():
            members = ordered_loops[other]["tasks"]
            first, last = min(members), max(members)
            if not tasks[first]["elements"] or not tasks[last]["elements"]:
                continue
            entry_y, exit_y = top + first * row_height, top + last * row_height
            if max(y1, entry_y) <= min(y2, exit_y):
                right_ink = max(right_ink, lane_x + halo_width / 2)
            if y1 <= entry_y <= y2:
                entry_x = positions[first, tasks[first]["elements"] - 1][0] + 16
                # markerWidth=6, refX=9 in a 10-unit viewBox; units=strokeWidth.
                right_ink = max(right_ink, entry_x + 6 * 0.9 * loop_stroke_width)
        loop_bounds[depth] = left, y1, right_ink + loop_padding[depth], y2
    # Nested loops can share an entry row. Stack their two-line captions in
    # the right margin, independently of the exact return-arrow coordinates.
    loop_label_y: dict[int, int] = {}
    next_caption_y = 0
    for depth, loop in sorted(
        enumerate(ordered_loops),
        key=lambda item: (min(item[1]["tasks"], default=0), item[0]),
    ):
        if not loop["tasks"]:
            continue
        label_y = max(top + min(loop["tasks"]) * row_height - 20, next_caption_y)
        loop_label_y[depth] = label_y
        next_caption_y = label_y + 56
    legend_y = max(bottom + 72, max(loop_label_y.values(), default=0) + 64)
    height = max(height, legend_y + 56)
    colours = [("#337cbb", "#337cbb"), ("#328b42", "#328b42"), ("#b87316", "#b87316")]
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" id="{id_prefix}-root" class="workflow-graph" viewBox="0 0 {width} {height}" '
        'role="group" aria-labelledby="diagram-title diagram-description">',
        f'<title id="diagram-title">{escape(graph["title"])}</title>',
        '<desc id="diagram-description">Task rows and element dependencies from each element\'s first available iteration. '
        "Numbers inside squares are local element numbers. Dashed coloured arrows "
        "connect each loop exit to its entry row. Large sets and their links are "
        "abbreviated. Direct links implied by longer paths are omitted. "
        "Long fan-out dependencies sharing a source use one trunk and a branch dot. "
        "Line crossings without dots are not dependency junctions.</desc>",
        '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" '
        'markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
        '<path d="M 0 0 L 10 5 L 0 10 z" fill="context-stroke"/></marker></defs>',
        "<style>svg.workflow-graph{"
        "--wf-bg:var(--color-background-primary,#fff);"
        "--wf-text:var(--color-foreground-primary,#243344);"
        "--wf-muted:var(--color-foreground-secondary,#56677a);"
        "--wf-hover:var(--color-background-secondary,#f4f6f8)}"
        "@media(prefers-color-scheme:dark){svg.workflow-graph{"
        "--wf-bg:var(--color-background-primary,#131416);"
        "--wf-text:var(--color-foreground-primary,#f0f0f0);"
        "--wf-muted:var(--color-foreground-secondary,#b8b8b8);"
        "--wf-hover:var(--color-background-secondary,#202326)}}"
        "text{font-family:system-ui,-apple-system,Segoe UI,sans-serif;fill:var(--wf-text)}"
        ".name{font-size:21px;font-weight:600}"
        ".schema{font-family:ui-monospace,Consolas,monospace;font-size:15px;fill:var(--wf-muted)}"
        ".muted{fill:var(--wf-muted);font-size:16px}"
        ".edge{fill:none;stroke:var(--wf-muted);stroke-width:1.8;stroke-linejoin:round}"
        ".dependency-trunk{fill:none;stroke:var(--wf-muted);stroke-width:1.8;stroke-linejoin:round}"
        ".dependency-route{pointer-events:none}.junction{fill:var(--wf-muted)}"
        f".edge-halo{{fill:none;stroke:var(--wf-bg);stroke-width:{halo_width};stroke-linejoin:round}}"
        ".row{stroke:var(--wf-muted);stroke-opacity:.3;stroke-dasharray:4 6}"
        ".node{fill:#7044a0;stroke:var(--wf-bg);stroke-width:2}"
        ".diagram-task{cursor:pointer}.task-link{cursor:pointer;text-decoration:none}"
        ".task-highlight{fill:transparent;stroke:none;pointer-events:all;outline:none}"
        ".task-background{fill:transparent;pointer-events:none}"
        ".task-background.is-expanded{fill:var(--wf-hover)}"
        ".task-link:hover .name,.task-link:focus-visible .name{text-decoration:underline}"
        ".task-inputs{display:none}.is-expanded .task-inputs{display:block}"
        ".input-value{font-family:ui-monospace,Consolas,monospace;font-size:14px;fill:var(--wf-muted)}"
        ".element-number{fill:white;font-size:12px;font-weight:600;text-anchor:middle}"
        f".loop{{fill:none;stroke-width:{loop_stroke_width};stroke-dasharray:8 6;stroke-linejoin:round}}</style>",
        f'<rect width="{width}" height="{height}" rx="12" fill="var(--wf-bg)"/>',
        '<text x="64" y="24" class="muted">Task / schema</text>',
        '<text x="488" y="24" class="muted">Elements →</text>',
    ]
    # Coloured regions contain element space, leaving labels and route lanes clear.
    for depth, loop in enumerate(ordered_loops):
        if depth not in loop_bounds:
            continue
        fill, _ = colours[depth % len(colours)]
        band_left, y1, band_right, y2 = loop_bounds[depth]
        parts.append(
            f'<rect class="loop-region" data-loop="{escape(loop["name"], quote=True)}" '
            f'x="{band_left}" y="{y1}" width="{band_right-band_left}" '
            f'height="{y2-y1}" rx="12" fill="{fill}" fill-opacity=".14"/>'
        )
    # Place the cue below all connectors and elements so hover cannot obscure them.
    for ti in range(len(tasks)):
        y = top + ti * row_height
        parts.append(
            f'<rect class="task-background" data-task-index="{ti}" x="10" y="{y-45}" width="390" height="104"/>'
        )
        parts.append(
            "<style>svg.workflow-graph:has("
            f'.diagram-task[data-task-index="{ti}"]:is(:hover,:focus-within)) '
            f'.task-background[data-task-index="{ti}"]'
            "{fill:var(--wf-hover)}</style>"
        )
    for ti, task in enumerate(tasks):
        y = top + ti * row_height
        row_left = min(
            480,
            min(
                (
                    px
                    for (task_index, _), (px, _) in positions.items()
                    if task_index == ti
                ),
                default=505,
            )
            - 25,
        )
        parts.append(f'<line x1="{row_left}" x2="709" y1="{y}" y2="{y}" class="row"/>')
    visible = [
        tuple(edge)
        for edge in edges
        if (edge[0], edge[1]) in positions and (edge[2], edge[3]) in positions
    ]
    incoming: dict[tuple[int, int], list[tuple[int, ...]]] = {}
    outgoing: dict[tuple[int, int], list[tuple[int, ...]]] = {}
    long_groups: dict[tuple[int, int, int], list[tuple[int, ...]]] = {}
    for edge in visible:
        st, se, tt, te = edge
        incoming.setdefault((tt, te), []).append(edge)
        outgoing.setdefault((st, se), []).append(edge)
        if tt != st + 1:
            # A shared trunk always has exactly ONE source element. In particular,
            # never turn distinct one-to-one dependencies into an all-to-all bus.
            long_groups.setdefault((st, se, tt), []).append(edge)
    representative = {edge: group[0] for group in long_groups.values() for edge in group}
    outgoing = {
        node: list(dict.fromkeys(representative.get(edge, edge) for edge in links))
        for node, links in outgoing.items()
    }

    def offset(group: list[tuple[int, ...]], edge: tuple[int, ...]) -> float:
        step = min(7.0, 22.0 / max(1, len(group) - 1))
        return (group.index(edge) - (len(group) - 1) / 2) * step

    def route_start(st: int, tt: int) -> None:
        parts.append(
            f'<g class="dependency-route" data-source-task="{st}" data-target-task="{tt}">'
        )

    def draw_path(
        path: str, edge: tuple[int, ...] | None = None, lane: float | None = None
    ) -> None:
        parts.append(f'<path d="{path}" class="edge-halo"/>')
        attributes = f' data-lane="{lane}"' if lane is not None else ""
        if edge is None:
            parts.append(f'<path d="{path}" class="dependency-trunk"{attributes}/>')
        else:
            st, se, tt, te = edge
            parts.append(
                f'<path d="{path}" class="edge" data-source="{st}:{se}" '
                f'data-target="{tt}:{te}"{attributes} marker-end="url(#arrow)"/>'
            )

    keys = list(long_groups)
    lane_step = min(10.0, 36.0 / max(1, len(keys) - 1))
    centre_lanes: list[tuple[float, int, int, tuple[int, int]]] = []
    for group_index, (group_key, group) in enumerate(long_groups.items()):
        st, se, tt = group_key
        x1, y1 = positions[(st, se)]
        x1 += offset(outgoing[(st, se)], group[0])
        y2 = top + tt * row_height
        lane = 444 + group_index * lane_step
        source_groups = [candidate for candidate in keys if candidate[:2] == (st, se)]
        target_groups = [candidate for candidate in keys if candidate[2] == tt]
        exit_y = y1 + 30 + source_groups.index(group_key) * 10
        target_slot = target_groups.index(group_key)
        mode = presentation.get("long_connection_routes", {}).get(tasks[st]["name"])
        clear = clear_vertical_route(positions, st, tt, x1)
        # Keep independent trunks distinct when their vertical extents overlap.
        occupied = any(
            abs(px - x1) < 18 and max(st, a) < min(tt, b) and source != (st, se)
            for px, a, b, source in centre_lanes
        )
        centred = mode == "centre" or (mode != "gutter" and clear and not occupied)
        if centred:
            if not clear:
                raise ValueError(
                    f'Centre route for {tasks[st]["name"]} intersects an intermediate element'
                )
            lane = x1
            centre_lanes.append((x1, st, tt, (st, se)))
        route_start(st, tt)
        if len(group) > 1:
            targets = []
            for edge in group:
                target = (tt, edge[3])
                x2, _ = positions[target]
                targets.append((edge, x2 + offset(incoming[target], edge)))
            junction_x = (min(x for _, x in targets) + max(x for _, x in targets)) / 2
            junction_y = y2 - 52 - target_slot * 16
            if centred:
                junction_x = x1
                path = f"M {x1},{y1+15} V {junction_y}"
            else:
                path = f"M {x1},{y1+15} V {exit_y} H {lane} V {junction_y} H {junction_x}"
            draw_path(path, lane=lane)
            # The junction means all branches share the same upstream element;
            # crossings elsewhere stay separated by the white line casing.
            for edge, x2 in targets:
                mid = (junction_y + y2 - 16) / 2
                draw_path(
                    f"M {junction_x},{junction_y} C {junction_x},{mid} {x2},{mid} {x2},{y2-16}",
                    edge,
                )
            parts.append(
                f'<circle class="junction" cx="{junction_x}" cy="{junction_y}" r="3.2" '
                f'data-source="{st}:{se}"><title>Shared source: task {st+1}, element {se+1}; '
                f"{len(group)} visible destinations</title></circle>"
            )
        else:
            edge = group[0]
            target = (tt, edge[3])
            x2, _ = positions[target]
            x2 += offset(incoming[target], edge)
            entry_y = y2 - 36 - target_slot * 12
            draw_path(
                (
                    f"M {x1},{y1+15} V {entry_y} H {x2} V {y2-16}"
                    if centred
                    else f"M {x1},{y1+15} V {exit_y} H {lane} V {entry_y} H {x2} V {y2-16}"
                ),
                edge,
                lane,
            )
        parts.append("</g>")
    # Adjacent dependencies keep their individual element relationships.
    for edge in visible:
        st, se, tt, te = edge
        if tt != st + 1:
            continue
        x1, y1 = positions[(st, se)]
        x2, y2 = positions[(tt, te)]
        x1 += offset(outgoing[(st, se)], edge)
        x2 += offset(incoming[(tt, te)], edge)
        mid = (y1 + y2) / 2
        route_start(st, tt)
        draw_path(f"M {x1},{y1+15} C {x1},{mid} {x2},{mid} {x2},{y2-16}", edge)
        parts.append("</g>")
    # Return arrows attach to real entry/exit nodes, separately from data edges.
    for depth, loop in enumerate(ordered_loops):
        if not loop["tasks"] or any(
            not tasks[ti]["elements"] for ti in (loop["tasks"][0], loop["tasks"][-1])
        ):
            continue
        _, stroke = colours[depth % len(colours)]
        first, last = min(loop["tasks"]), max(loop["tasks"])
        first_e, last_e = tasks[first]["elements"] - 1, tasks[last]["elements"] - 1
        x1, y1 = positions[(last, last_e)]
        x2, y2 = positions[(first, first_e)]
        lane = loop_lanes[depth]
        path = f"M {x1+14},{y1} H {lane} V {y2} H {x2+16}"
        description = f'Loop {loop["name"]}; {loop["iterations"]} configured iterations'
        if loop.get("termination"):
            description += "; exact termination: " + loop["termination"]
        parts.append(f'<path d="{path}" class="edge-halo"/>')
        parts.append(
            f'<path d="{path}" class="loop" stroke="{stroke}" '
            f'data-exit-task="{last}" data-entry-task="{first}" '
            f'marker-end="url(#arrow)"><title>{escape(description)}</title></path>'
        )
        label = presentation.get("loop_labels", {}).get(
            loop["name"], readable_name(loop["name"])
        )
        # Keep all loop captions outside the outermost return path.
        label_x = max(756, max(bounds[2] for bounds in loop_bounds.values()) + 12)
        parts.append(
            f'<g class="loop-label" data-loop="{escape(loop["name"], quote=True)}">'
            f'<text x="{label_x}" y="{loop_label_y[depth]}" font-size="16" font-weight="650" '
            f'style="fill:{stroke}">{escape(label)}</text>'
        )
        parts.append(
            f'<text x="{label_x}" y="{loop_label_y[depth]+24}" class="muted">{loop["iterations"]} configured iterations</text></g>'
        )
        if termination := loop.get("termination"):
            label = presentation.get("termination_labels", {}).get(
                loop["name"], "Stop when condition is met"
            )
            y = top + loop["termination_task"] * row_height + 49
            parts.append(
                f'<text x="64" y="{y}" font-size="15" style="fill:{stroke}">'
                f"<title>{escape(termination)}</title>{escape(label)}</text>"
            )
    for ti, task in enumerate(tasks):
        y = top + ti * row_height
        count = task["elements"]
        label = presentation.get("task_labels", {}).get(
            task["name"], readable_name(task["name"])
        )
        short_schema = (
            task["name"] if len(task["name"]) <= 36 else task["name"][:33] + "…"
        )
        schema = task.get("schema", task["name"])
        href = (task_links or {}).get(schema)
        tooltip = f"{label} | Schema: {schema} | {count} element{'s' if count != 1 else ''}. Click to show defined inputs."
        inputs = task_inputs[ti] if task_inputs and ti < len(task_inputs) else []
        input_names = [
            textwrap.wrap(name, width=38, break_on_hyphens=False) or [name]
            for name, _ in inputs
        ]
        panel_height = (
            20 + sum((len(lines) + 1) * 20 + 8 for lines in input_names) if inputs else 48
        )
        panel_id = f"{id_prefix}-inputs-{ti}"
        parts.append(
            f'<g class="diagram-task" role="group" data-task-index="{ti}" '
            f'data-row-y="{y}" data-panel-height="{panel_height}" '
            f'aria-label="{escape(tooltip, quote=True)}"><title>{escape(tooltip)}</title>'
        )
        parts.append(
            f'<rect class="task-highlight" x="10" y="{y-45}" width="390" height="104" '
            f'role="button" tabindex="0" aria-expanded="false" aria-controls="{panel_id}" '
            f'aria-label="Show defined inputs for {escape(label, quote=True)}"/>'
        )
        title = f'<text x="64" y="{y-13}" class="name">{escape(label)}</text>'
        if href:
            title = (
                f'<a class="task-link" href="{escape(href, quote=True)}" tabindex="0" '
                f'aria-label="Open task schema documentation: {escape(label, quote=True)}">{title}</a>'
            )
        parts.extend(
            [
                f'<circle class="task-number-disc" cx="32" cy="{y-20}" r="14" fill="#087e9b"/>',
                f'<text x="32" y="{y-15}" text-anchor="middle" style="fill:white;font-size:16px">{ti+1}</text>',
                title,
                f'<text x="64" y="{y+9}" class="schema"><title>{escape(task["name"])}</title>{escape(short_schema)}</text>',
                f'<text x="64" y="{y+30}" class="muted">{count} element{"s" if count != 1 else ""}</text>',
                f'<text x="382" y="{y-13}" class="inputs-chevron muted" aria-hidden="true">›</text>',
            ]
        )
        element_parts_start = len(parts)
        for index in visible_elements(count):
            x, _ = positions[(ti, index)]
            parts.append(
                f'<rect x="{x-14}" y="{y-14}" width="28" height="28" rx="3" '
                f'class="node" data-task="{ti}" data-element="{index}">'
                f"<title>Task {ti+1}, element {index+1}</title></rect>"
            )
            parts.append(
                f'<text x="{x}" y="{y+4}" class="element-number">{index+1}</text>'
            )
        if count > 6:
            # Three geometric dots centre on the row and in the actual omitted
            # interval, independently of font baselines and glyph metrics.
            last_before_gap = visible_elements(count)[-2]
            ellipsis_x = (
                positions[(ti, last_before_gap)][0] + positions[(ti, count - 1)][0]
            ) / 2
            parts.append(
                f'<g class="ellipsis" data-task="{ti}" aria-label="Omitted elements">'
            )
            for delta in (-7, 0, 7):
                parts.append(
                    f'<circle cx="{ellipsis_x+delta}" cy="{y}" r="1.75" fill="var(--wf-text)"/>'
                )
            parts.append("</g>")
        element_parts = parts[element_parts_start:]
        del parts[element_parts_start:]
        parts.append(f'<g id="{panel_id}" class="task-inputs" aria-hidden="true">')
        parts.append(
            f'<rect x="10" y="{y+60}" width="390" height="{panel_height-1}" fill="var(--wf-hover)"/>'
        )
        input_y = y + 80
        for (name, value), name_lines in zip(inputs, input_names, strict=True):
            full = f"{name}: {json.dumps(value, ensure_ascii=False, default=str)}"
            value_text = json.dumps(value, ensure_ascii=False, default=str)
            short = value_text if len(value_text) <= 38 else value_text[:35] + "\u2026"
            for line in name_lines:
                parts.append(
                    f'<text x="64" y="{input_y}" class="input-value" font-weight="600">{escape(line)}</text>'
                )
                input_y += 20
            parts.append(
                f'<text x="64" y="{input_y}" class="input-value"><title>{escape(full)}</title>{escape(short)}</text>'
            )
            input_y += 28
        if not inputs:
            parts.append(
                f'<text x="64" y="{y+80}" class="input-value">No defined inputs.</text>'
            )
        parts.append("</g></g>")
        parts.extend(element_parts)
    parts.append(
        f'<text x="28" y="{legend_y}" class="muted">Squares: elements · solid arrows: simplified dependencies</text>'
    )
    parts.append(
        f'<text x="28" y="{legend_y+27}" class="muted">Dots: shared branches · dashed arrows: loops · …: omitted elements and links</text>'
    )
    script = (Path(__file__).parent / "data/workflow_diagrams.js").read_text(
        encoding="utf-8"
    )
    parts.append(
        "<script><![CDATA[\n"
        + script.replace("__WORKFLOW_ROOT__", f"{id_prefix}-root")
        + "\n]]></script>"
    )
    parts.append("</svg>")
    svg = "\n".join(parts) + "\n"
    svg = svg.replace(
        'aria-labelledby="diagram-title diagram-description"',
        f'aria-labelledby="{id_prefix}-diagram-title {id_prefix}-diagram-description"',
    )
    for identifier in ("diagram-title", "diagram-description", "arrow"):
        svg = svg.replace(f'id="{identifier}"', f'id="{id_prefix}-{identifier}"')
        svg = svg.replace(f"url(#{identifier})", f"url(#{id_prefix}-{identifier})")
    return svg


if __name__ == "__main__":
    main()
