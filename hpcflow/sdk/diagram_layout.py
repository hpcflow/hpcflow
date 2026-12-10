"""Deterministic row placement for initial-element workflow schematics."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any


def visible_elements(count: int) -> list[int]:
    """Show larger abbreviated rows with an extra marker, retaining real indices."""
    if count <= 6:
        return list(range(count))
    return [0, 1, 2, count - 1] if count >= 100 else [0, 1, count - 1]


def layout_positions(
    tasks: Sequence[dict[str, Any]],
    edges: Sequence[Sequence[int]],
    offsets: dict[str, float],
    *,
    top: int = 76,
    row_height: int = 128,
) -> dict[tuple[int, int], tuple[float, float]]:
    """Shift whole rows to clear vertical trunks and avoid crossing fan-out branches.

    Manual offsets lock a row. A bounded coordinate search favours the original
    layout and adjacent-task alignment; it never changes dependencies or order.
    Only representative markers participate in this schematic layout.
    """
    base: dict[tuple[int, int], float] = {}
    for ti, task in enumerate(tasks):
        count = task["elements"]
        shown = visible_elements(count)
        # Every row uses the same column pitch. Reserve one column for an
        # ellipsis, rather than stretching shorter rows across the full width.
        abbreviated = count > 6
        columns = len(shown) + int(abbreviated)
        left = 591 - (columns - 1) * 40 / 2
        for column, ei in enumerate(shown):
            if abbreviated and ei == count - 1:
                column += 1
            base[ti, ei] = left + column * 40
    shifts = {ti: float(offsets.get(task["name"], 0)) for ti, task in enumerate(tasks)}
    locked = {ti for ti, task in enumerate(tasks) if task["name"] in offsets}
    links = [
        tuple(edge)
        for edge in edges
        if tuple(edge[:2]) in base and tuple(edge[2:]) in base
    ]
    groups: dict[tuple[int, int, int], list[int]] = {}
    for st, se, tt, te in links:
        if tt > st + 1:
            groups.setdefault((st, se, tt), []).append(te)

    def coordinates() -> dict[tuple[int, int], float]:
        return {node: x + shifts[node[0]] for node, x in base.items()}

    def obstacles(xs: dict[tuple[int, int], float]) -> tuple[int, set[int]]:
        penalty = 0
        movable = set()
        for (st, se, tt), _ in groups.items():
            x = xs[st, se]
            for (row, _), px in xs.items():
                if st < row < tt and abs(px - x) < 18:
                    penalty += 1000
                    movable.add(row)
            for (other_st, other_se, target), targets in groups.items():
                if (
                    (other_st, other_se) == (st, se)
                    or not st < target < tt
                    or len(targets) < 2
                ):
                    continue
                low = min(xs[target, te] for te in targets) - 22
                high = max(xs[target, te] for te in targets) + 22
                if low < x < high:
                    penalty += 700
                    movable.add(st)
        return penalty, movable

    def score() -> float:
        xs = coordinates()
        blocked, _ = obstacles(xs)
        return (
            blocked
            + sum(abs(value) / 8 for row, value in shifts.items() if row not in locked)
            + sum(
                abs(xs[st, se] - xs[tt, te]) / 20
                for st, se, tt, te in links
                if tt == st + 1
            )
        )

    for _ in range(2):
        _, candidates = obstacles(coordinates())
        improved = False
        for row in sorted(candidates - locked):
            row_x = [x for (ti, _), x in base.items() if ti == row]
            if not row_x:
                continue
            xs = coordinates()
            # Corridor boundaries plus node clearances keep the search small.
            anchors = {420.0, 435.0, 480.0, 591.0, 699.0}
            anchors.update(x + delta for x in xs.values() for delta in (-22, 22))
            possible = {0.0, shifts[row]}
            possible.update(anchor - x for anchor in anchors for x in row_x)
            possible = {
                value
                for value in possible
                if 420 <= min(row_x) + value and max(row_x) + value <= 699
            }
            original = shifts[row]
            best, best_score = original, score()
            for value in sorted(possible, key=lambda value: (abs(value), value)):
                shifts[row] = value
                candidate_score = score()
                if candidate_score < best_score - 1e-8:
                    best, best_score = value, candidate_score
            shifts[row] = best
            improved |= best != original
        if not improved:
            break
    result: dict[tuple[int, int], tuple[float, float]] = {
        node: (x, top + node[0] * row_height) for node, x in coordinates().items()
    }
    for (ti, _), (x, _) in result.items():
        if not 420 <= x <= 699:
            raise ValueError(
                f'Task x offset for {tasks[ti]["name"]} puts elements outside the diagram area'
            )
    return result


def clear_vertical_route(
    positions: dict[tuple[int, int], tuple[float, float]],
    st: int,
    tt: int,
    x: float,
) -> bool:
    """A straight trunk must not pass through an intermediate visible marker."""
    return not any(
        st < row < tt and abs(px - x) < 18 for (row, _), (px, _) in positions.items()
    )
