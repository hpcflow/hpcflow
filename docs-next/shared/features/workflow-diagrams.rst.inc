Generate a schematic from any parsed workflow template using the shared SDK:

.. code-block:: python

   from pathlib import Path
   from hpcflow.sdk.diagrams import render_template

   Path("workflow.svg").write_text(render_template(template), encoding="utf-8")

Open the SVG in a browser to expand a task and inspect its inputs. The file includes its
interaction code and follows the system light/dark theme. When embedded inline
in this documentation, it follows the site's theme instead. It needs no external
diagramming service, Sphinx installation or plotting package.

Template planning uses a temporary JSON workflow store and removes it afterwards.
It preserves the caller's template and uses its application's configuration,
template components and real input files. Configure these prerequisites first.
The original YAML is not copied or reread: a parsed demo template remains usable
after its temporary source YAML has been removed.
Normal template expressions and input preparation are evaluated; task commands
are neither executed nor submitted. Missing files or unresolved inputs raise
the normal planning errors; the generator does not invent replacement inputs.

An existing workflow can be inspected without creating another store:

.. code-block:: python

   from hpcflow.sdk.diagrams import write_workflow_diagram, graph_from_workflow

   workflow = app.Workflow("path/to/workflow")
   write_workflow_diagram(workflow, "workflow.svg")
   graph = graph_from_workflow(workflow)

``render_workflow(workflow)`` returns the SVG string instead of writing a file.
``graph_from_workflow`` returns tasks, full element dependencies, symbolic loops
and defined inputs. Pass this mapping to ``render_svg(graph)`` to render it again.
Task names are unique identifiers; schema names are recorded separately, allowing
several differently parametrised tasks to link to the same schema page.

Layout and links
----------------

The layout prefers straight vertical connections when intermediate elements leave
space. It shifts whole task rows to clear blocked routes and avoid crossing
fan-out branches. Task order and dependency relationships remain unchanged.
Remaining long connections use separate lanes; redundant dependencies are omitted
only when another element-level path already connects the same elements.

These are deterministic layout heuristics, rather than a guarantee of a
crossing-free diagram. Complex graphs may still benefit from manual hints:

.. code-block:: python

   svg = render_template(
       template,
       presentation={
           "task_labels": {"analyse": "Analyse results"},
           "task_x_offsets": {"analyse": -20},
           "long_connection_routes": {"analyse": "gutter"},
       },
       task_links={"analyse_schema": "https://example.org/tasks/analyse.html"},
   )

Use actual task and schema names from your workflow. ``task_x_offsets`` locks a
row's position, including an explicit zero offset. ``centre`` requests a vertical
route through the source element's centre; ``gutter`` forces an outside lane.
A requested centre route that still intersects an intermediate element is rejected.
``task_links`` links titles only and is optional; the generator does not infer a
documentation URL for a custom schema.

When embedding multiple SVGs inline on one page, pass a different ``id_prefix``
to each rendering call so its accessibility labels and interaction IDs are unique.

Scope
-----

The schematic shows task/element space, rather than execution timing or detailed
parameter dataflow. Large rows show representative elements and omit links to
hidden elements. The graph mapping retains the complete dependencies. Each
element's first available iteration is used; when inspecting an already-running
workflow, this includes elements that were created dynamically. Loops show their
configured bounds and termination conditions without expanding every iteration.
