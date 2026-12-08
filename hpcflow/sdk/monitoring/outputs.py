"""Read saved output parameters for a compact terminal view; never query schedulers."""

from __future__ import annotations

from reprlib import Repr
from typing import TYPE_CHECKING, Any

import numpy as np
from rich.table import Table
from rich.text import Text

if TYPE_CHECKING:
    from hpcflow.sdk.core.workflow import Workflow


def format_output(value: Any) -> str:
    """Bound representation size without expanding large arrays or custom objects."""
    if isinstance(value, np.ndarray):
        if value.size > 6:
            return f"array(shape={value.shape}, dtype={value.dtype})"
        value = value.tolist()
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float):
        return format(value, ".12g")
    if value is not None and not isinstance(
        value, (str, int, float, bool, list, tuple, dict)
    ):
        return f"<{type(value).__name__}>"
    formatter = Repr()
    formatter.maxlist = formatter.maxtuple = formatter.maxdict = 6
    formatter.maxstring = formatter.maxother = 80
    formatter.maxlevel = 2
    text = formatter.repr(value)
    return text if len(text) <= 160 else text[:157] + "..."


def output_table(workflow: Workflow, limit: int = 100) -> Table:
    """Show declared outputs of each element's last non-skipped iteration.

    Stored None is distinct from an unset output. Array archives are identified
    without decompressing them; ordinary array values get compact summaries.
    """
    if limit < 1:
        raise ValueError("Output row limit must be positive.")
    table = Table(title=Text(f"Outputs: {workflow.name}"))
    for heading in ("Task", "Element", "Iteration", "Output", "Value"):
        table.add_column(heading, overflow="fold")
    archives = set(workflow.list_array_outputs())
    for task in workflow.tasks:
        for element in task.elements:
            iteration = element.latest_iteration_non_skipped
            if iteration is None:
                continue
            data_index = iteration.get_data_idx()
            for name in iteration.get_parameter_names("outputs"):
                if table.row_count == limit:
                    table.caption = (
                        f"Limited to {limit} rows. Increase --output-limit to see more."
                    )
                    return table
                path = f"outputs.{name}"
                indices = [
                    index
                    for key, value in data_index.items()
                    if key == path or key.startswith(path + ".")
                    for index in (value if isinstance(value, list) else [value])
                ]
                if name in archives:
                    value_text = "array archive (use export-array-output)"
                elif not indices or not all(workflow.get_parameter_set_statuses(indices)):
                    value_text = "<unset>"
                else:
                    value_text = format_output(iteration.get(path, raise_on_unset=True))
                table.add_row(
                    *map(
                        Text,
                        (
                            task.name,
                            str(element.index),
                            str(iteration.index),
                            name,
                            value_text,
                        ),
                    )
                )
    if table.row_count == 0:
        table.caption = "No output parameters."
    return table
