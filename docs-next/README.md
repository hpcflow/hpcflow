# Documentation prototype

Continuation notes: [documentation handoff](https://github.com/hpcflow/hpcflow/blob/677995e7b6e7fa8c876e69de02b7cc2df2f7d572/docs/documentation-handoff-2026-12-14.md)
and [environment provisioning handoff](https://github.com/hpcflow/hpcflow/blob/677995e7b6e7fa8c876e69de02b7cc2df2f7d572/docs/environment-provisioning-handoff-2026-12-14.md).
These links pin the checkpoint containing the implementation notes, validation,
repository state and outstanding integration work.

This directory contains three independent Sphinx/Furo sites: `hpcflow/`,
`matflow/`, and `matflow-landing/`. Furo is the theme used by the pipx site
inspected for this prototype: <https://pipx.pypa.io/stable/index.html>.
The six-section horizontal navigation is a small addition to Furo. Selecting a
section opens its overview and shows only that section's pages in the left sidebar.
Nested pages keep the same section active, with expandable groups and the current
page highlighted. Home and search pages show a short site menu instead. The
sidebar is generated from the existing Sphinx toctrees by `section_navigation.py`;
adding a page to a section's toctree also adds it to that section's sidebar.
Light/dark mode, mobile navigation, search and copy buttons use the theme and
Sphinx extensions. No application import or notebook execution is needed.

Both projects' existing `docs/` directories are untouched. All prototype files
live here for review; MatFlow does not need to be modified to preview its site.

## First-run walkthrough draft

Start at `hpcflow/install/index.rst` or `matflow/install/index.rst`.
Install & setup owns package installation, Python execution configuration,
verification and setup troubleshooting. Shared setup prose lives in
`shared/setup/`, with each application owning its CLI commands.

The user guide is organised into Getting started, Features and Tutorials.
Getting started links to setup as a prerequisite, then walks through copying and
running a demo, inspecting outputs and changing one input. Features explains
individual capabilities and stays expanded in the sidebar. Tutorials combines
capabilities into a complete parameter study, using number generation for
hpcflow and elastic response for MatFlow. The separate Tasks section documents individual schemas with multiple
parameterisations; the Workflows gallery remains a catalogue of complete examples.
The task catalogue covers five teaching schemas and selected existing MatFlow
schemas for volume-element generation and random-texture sampling. Related
schemas are grouped by objective in the Tasks sidebar, with methods nested
beneath each objective. Generate volume element includes random Voronoi and
phase-statistics generation with DREAM.3D. Its schema and
script listings reuse the versioned demo snapshots, while task selections and
explanations live under each site's `tasks/` directory.

Common workflow troubleshooting lives in `shared/first-run/`; each site owns its
demo choice and expected results. Tasks, Parameters and Sequences continue through
the same copied demo using CLI execution and output tables. The CLI examples
require the directory-template, bundled-demo and output-table features; use
matching application and SDK versions. The first-run and parameter-study cases
have been exercised using isolated configurations with the matching checkouts.

## Build and view

From the hpcflow repository root, using Python 3.11 or newer:

```console
python -m venv docs-next/.venv
```

Activate that environment (`docs-next/.venv/Scripts/Activate.ps1` on PowerShell,
or `source docs-next/.venv/bin/activate` on Linux/macOS), then run:

```console
python -m pip install -r docs-next/requirements.txt
python docs-next/build.py
python -m http.server 8000 --bind 127.0.0.1 --directory docs-next/_build
```

Open <http://127.0.0.1:8000/> and choose a site. Serving the common output root
keeps the MatFlow landing page's links to its docs working. Every build treats
Sphinx warnings as errors and checks local links and assets. The output can also be opened as local HTML, though
search works best through the local server.

## Shared prose and application examples

`shared/` is the canonical source for common feature explanations. Application
pages assemble those fragments around their own examples using `shared-include`:

```rst
.. shared-include:: features/tasks-introduction.rst.inc

An application-specific worked example goes here.

.. shared-include:: features/tasks-details.rst.inc
```

Edit shared behavior in `shared/features/`. Edit scientific context, examples,
diagrams and expected results in the application's page or `examples/` directory.
The remaining shorter feature pages also use shared fragments, so expanding them
will not require keeping duplicate explanations in sync. References in shared
prose resolve within the site being built; keep common feature page names aligned.

hpcflow builds from the canonical fragments. MatFlow builds from the checked-in
`matflow/_shared/` snapshot. Its `lock.json` pins an exact **content revision**
(SHA-256 of normalized file paths and content), rather than a moving Git branch.
This gives an offline, independently upgradable downstream copy. The snapshot is
generated output committed for distribution; do not edit it directly. A mismatch
or missing lock fails the build. Git's LF/CRLF conversion does not change the pin.

To accept an upstream documentation update:

```console
python docs-next/shared_docs.py
python docs-next/build.py
python -m unittest discover -s docs-next/tests -v
```

Review the MatFlow rendering and commit the updated snapshot and lock together.
An upstream prose change alone does not change MatFlow's rendered documentation.
Only the explicit export updates its pin.

To preview shared edits in both sites without accepting a downstream update:

```powershell
$env:HPCFLOW_DOCS_SHARED_ROOT = (Resolve-Path docs-next/shared).Path
python docs-next/build.py
Remove-Item Env:HPCFLOW_DOCS_SHARED_ROOT
```

On Linux/macOS, use
`HPCFLOW_DOCS_SHARED_ROOT="$PWD/docs-next/shared" python docs-next/build.py`.
The override is deliberately explicit and never rewrites the downstream lock.

The prototype still keeps both sites in this repository. When moving MatFlow's
site to its own repository, retain its application pages, examples and `_shared`
snapshot; reuse the common Sphinx tooling from hpcflow. Exporting from a selected
hpcflow checkout does not require a patch series or another repository:

```console
python PATH/TO/hpcflow/docs-next/shared_docs.py --source PATH/TO/hpcflow/docs-next/shared --destination PATH/TO/matflow/docs-next/_shared
```

The shared content revision is independent of package releases. If a page starts
documenting a new engine feature, update MatFlow's engine compatibility and shared
snapshot together. Its independently owned examples must still be run against the
MatFlow/hpcflow versions being documented.

## Runnable feature examples

The tasks, parameters and sequences guides use two small teaching workflows:

* `hpcflow/examples/numbers/`: generate numbers, square them and calculate a mean.
* `matflow/examples/elasticity/`: generate a synthetic elastic stress-strain curve
  and estimate its Young's modulus, with explicit GPa/MPa conversion.

The base YAML and scripts are snapshots of the shipped `numbers/` and `elasticity/`
demo bundles. `teaching-manifest.json` records their source commits, local-change
flags and normalized content hashes. Refresh them from selected application
checkouts rather than maintaining separate copies by hand:

```console
python docs-next/sync_teaching_examples.py --hpcflow-repo PATH --matflow-repo PATH
```

The docs-owned `paired.yaml` and `combined.yaml` files show complete replacements
for the first item under `tasks:`. They remove fixed inputs supplied by sequences
and preserve the remaining inputs. Readers paste those edits into the copied
demo's YAML, then use `go` and `show --outputs`. They are not standalone templates.

Sphinx builds create ZIPs containing only the versioned demo YAML and scripts,
under their named directory. They fail if a snapshot differs from its manifest.
The ZIPs contain no launcher or test harness. Normal builds use the checked-in
snapshots and do not need access to either application's source checkout.

To run all checks with both applications installed:

```console
python docs-next/check_examples.py
```

Use `--app hpcflow` or `--app matflow` to check one application. This maintainer
check configures and verifies Python, copies the installed demo, checks its files
against the snapshot, applies the exact displayed first-task replacements, and
runs all three cases through the CLI. It checks output tables, element counts and
stored result values. Configuration, registrations, caches and workflows live in
a private temporary directory. It is not distributed as an example entry point.

CI builds both sites and executes the hpcflow cases against the engine commit
recorded in `teaching-manifest.json`. This lets the documentation branch evolve
independently of engine releases. CI refuses snapshots with uncommitted source
changes. The MatFlow checks require the matching downstream package and SDK; they
can be run locally with the same command.

## Refresh examples

The themed gallery has sixteen example pages: thirteen curated repository snapshots
and three pages built around the versioned teaching demos. The repository
snapshots are copied from local checkouts, including uncommitted edits. `source-manifest.json` records the revision,
local-change status and workflow hashes. Normalised content hashes also check
that gallery downloads match their recorded snapshots across line-ending changes. These are documentation snapshots,
not claims that every example has been executed successfully.

With hpcflow and MatFlow checked out side by side:

```console
python docs-next/build.py --refresh
```

For another layout, pass `--hpcflow-repo PATH --matflow-repo PATH`.
Refresh reads the sibling checkout but writes only inside this directory.
It updates YAML snapshots, component-source metadata and workflow provenance
fragments under `workflows/_sources/`. It preserves authored workflow pages,
theme pages and indexes. Review those explanations when adopting a new snapshot;
the refresh does not attempt to rewrite scientific guidance automatically.
Normal builds and CI use the committed snapshots and do not require MatFlow,
network access to source repositories or scientific software installations.

## Pull-request previews

`.github/workflows/docs-next.yml` builds all sites on pull requests and uploads
`documentation-prototype` as an Actions artifact. Download and extract it, then
serve its root with `python -m http.server 8000 --bind 127.0.0.1`.

This is a downloadable preview, not a hosted PR URL. For hosted previews, configure
a dedicated GitHub Pages deployment branch or another static host before adding
deployment. Do not point experimental previews at the production docs domain.
The prototype workflow has read-only repository permissions and does not publish.
Hosting configuration and approval are still needed before that prerequisite in
the supplied notes is fully met.

## Content and migration decisions

The six navigation sections separate setup, the user guide, individual task
schemas, complete workflows, reference material and development. hpcflow explains the
engine; MatFlow adds scientific workflows. The separate landing site is a
starting point for matflow.io, with installation, community, project and citation
links. Proposed services and runtime features are explicitly labelled as future
work rather than presented as working features.

Tasks/task schemas, parameters and sequences now have worked examples and
expected results; the remaining feature pages are introductions. Full API/CLI signatures, configuration
schema trees and parameter constructors link to the current documentation until
their generators are migrated. Solver-specific tutorials use real YAML snapshots
and include task sequences, software requirements, adaptation guidance and
interpretation, while external-solver execution checks remain outstanding.
Theme pages also group the sidebar: hpcflow covers local workflows and parameter
studies; MatFlow covers learning, microstructure, texture, crystal plasticity and
uncertainty quantification, plus experimental data, calibration and phase-field
modelling. Interactive tags and the complete workflow catalogue
remain future work.

| Existing content | Prototype destination | Status |
| --- | --- | --- |
| Installation and alternative installs | `install/` | Rewritten introduction |
| Getting started | `user-guide/` | New short reader journey |
| How-to guides | `user-guide/features/` | Shared explanations; first three topics have runnable, application-specific examples |
| Demo workflows | `workflows/` | Sixteen example pages grouped by theme, including thirteen repository snapshots and Python-only teaching cases |
| Template components | `reference/catalogue.rst` | Counts and source links; generated detail pending |
| API, CLI, configuration schema | `reference/` | Existing generated references linked |
| Contributing and development | `development/` | New overview and migration roadmap |

Before cutover: migrate generated references, verify examples and solver versions,
review citations and case studies, agree on shared content ownership, add redirects
and version selection, and configure hosted PR previews. Search each site from its
own root; there is no combined search index. The plain standalone landing page
currently shares the docs theme, so its final marketing design can be reviewed
separately.

## Refresh production task documentation

Run `python docs-next/sync_task_catalogue.py` (or pass `--matflow-repo PATH`) to
refresh the selected production schemas and source listings.
`matflow/tasks/_sources/manifest.json` records their commit, source paths,
local-change status and normalised content hashes. This refresh is independent
of gallery and teaching-demo snapshots. Authored task pages and complete example
YAML stay unchanged so they can be reviewed when schema definitions change.
Documentation tests check provenance hashes and schema/input consistency;
external DREAM.3D and MATLAB/MTEX runs remain separate validation.

Production task input panels reuse parameter validation metadata through Valida's
existing tree renderer. Run the explicit refresh with `valida` installed in the
maintainer environment; normal builds consume the exported RST/HTML and do not
import it or MatFlow. Types and nested constraints come from parameter definitions,
defaults from the selected schema, and contextual YAML from task examples and
`matflow/tasks/input-examples.yaml`. Value-class fields are read without importing
the application. Teaching input types describe the calculation script contract;
they are not presented as formal parameter validation rules.

## Workflow diagram prototype

Eleven generated task/element diagrams appear on the numbers, parameter-sweeps,
minimal-shell, elasticity, subset-simulation, DAMASK tension and fitting gallery pages. They show initial
per-task element counts, actual resolved element dependencies, grouped fan-in,
and symbolic nested-loop regions. They are workflow diagrams; parameter nodes
and scientific illustrations belong to a later dataflow view.

The maintainer exporter uses hpcflow's workflow-construction and dependency APIs
in private temporary configuration/runtime directories and JSON stores. It does
not submit workflows, execute task scripts, or import MatFlow and its solver
dependencies. For subset simulation it embeds the selected task schemas from
the gallery's recorded MatFlow commit, read from the local Git object database.

With the matching hpcflow SDK installed in the maintainer environment:

```console
python docs-next/snapshot_workflow_diagrams.py
python docs-next/build.py
```

Pass `--matflow-repo PATH` if the sibling checkout is elsewhere. These are
maintainer export commands; readers continue using the normal application CLI.
The eleven gallery cases are explicitly selected in the exporter. Use
`--only tension_DAMASK_Al` (or another case name) to export a single gallery diagram.
Ordinary workflows can use the public API below without being added to this
curated exporter. Meta-task grouping and expanded runtime loop views are not shown.

The magnesium DAMASK delayed-acceptance subset-simulation page uses
`--only subset_simulation_DAMASK_Mg_DA`. Its pinned source has eleven top-level
tasks, expanded by the SDK into nineteen schematic rows. Schema snapshots retain
the inline meta-task definitions, and exported loop indices come from the planned
workflow rather than from the unexpanded YAML. Expanded inputs are stored per row
in graph JSON so that the coarse and fine models keep their own parametrisations.

Graph JSON is checked in under each site's `workflows/_diagrams/`, with source
hashes, engine revision/version and schema provenance. Normal builds verify the
hashes and render SVG using the lightweight SDK renderer and Python standard
library, without loading an application or requiring the sibling repository. A source change requires an explicit
re-export. Each figure links to its full-size SVG and underlying graph JSON.

Rows follow template order; diagrams are not execution timelines. Element
numbers are local to each task. Rows larger than six elements show representative
markers and omit connections to hidden elements, rather than inventing substitute
connections. The JSON retains all initial element links. Loop bands and dashed
return arrows describe configured control flow, not inferred parameter edges;
later iterations and stopping behaviour are not expanded.

Element columns use a fixed spacing for every row, centred on the same axis.
An abbreviated row reserves one column for the ellipsis instead of stretching
its markers to fill the available width.

Diagram labels can be customised in
`workflows/_diagrams/presentation/NAME.json`, using `task_labels`, `loop_labels`
and `termination_labels` mappings. These files are independent of the exported
graphs; refreshes preserve them. Rendering rejects references to missing tasks
or loops. Friendly task labels appear above the original schema names, element
numbers sit inside their markers, and exact termination expressions remain in
SVG tooltips and the graph JSON. Long dependencies use separate lanes and
crossing gaps; symbolic loop returns attach to their entry and exit task rows.

Workflow schematics omit a direct dependency when the same source and destination
elements are already connected by another directed path (transitive reduction).
This happens on the full initial element graph before representative markers are
selected, preserving necessary branches and grouped dependencies. Only SVG
presentation is simplified; pinned graph JSON retains the complete dependencies.
Configured loop returns remain separate and are not part of this reduction.

Diagrams are embedded with the `workflow-diagram` Sphinx directive as inline SVG,
so task titles can be followed as native links. Documented schemas are linked
automatically using Sphinx's relative page URLs. Other titles remain plain text;
they do not link to unrelated pages. Task blocks have a subtle, square hover
background without changing the connections or element styling. Hover and click
regions cover the task details only, excluding the schematic. Smaller number
discs and closer element columns keep the diagram compact horizontally.
The numbers and elasticity examples currently have schema links, while the
subset-simulation schemas and minimal shell test still need dedicated pages.

Each inline diagram has unique title and marker IDs, including when several
figures appear on one page. Full-size SVG downloads use links relative to their
Sphinx download directory. Build checks include those SVG links as well as the
inline links in HTML. Native SVG titles provide schema and element-count details.
Click the chevron or its task block, or focus the
input-toggle button and press Enter or Space, to expand the defined inputs in
the task-details column. Opening several panels moves subsequent
rows, connection paths and loop boundaries together. Clicking a task title follows
its documentation link without toggling the panel. Expansion uses the embedded
`hpcflow/sdk/data/workflow_diagrams.js` script, including in standalone SVG downloads;
ordinary diagrams and title links remain usable without JavaScript.

Input panels read the pinned workflow YAML, including the numbers example's
task override fragment. They show explicit `inputs` and input `sequences`, without
implying inherited defaults or resolved downstream values. Long values are
truncated for display; a tooltip retains the complete value.

The DAMASK tension diagram resolves its three tasks and command-file definitions
from the same pinned MatFlow revision as the gallery. Its Voronoi task links to
the existing schema page. Element counts describe workflow elements, independently
of the mechanical solver's internal loading increments. Export does not run DAMASK.

The Levenberg-Marquardt fitting diagram shows initial element counts of 1, 1, 4
and 1, including the reference-data branch and grouped model evaluations. Its
named-task optimisation loop is shown symbolically, with a convergence label.
Use `--only lm_fit_toy_model` to refresh it without re-exporting the other cases.

The crystal-plasticity fitting example adds a five-task schematic with element
counts 1, 1, 1, 4 and 1. Its convergence-aware workflow is pinned separately in
`source-manifest.json` via `workflow_revisions`, and its schema/command-file
snapshot uses that same revision. Other gallery snapshots keep their existing
revision. A full gallery refresh adopts a single new checkout revision for all
examples, after which graph snapshots must be reviewed and regenerated.

The diagram exporter resolves demo-data references to symbolic private paths;
experimental data are neither downloaded nor read. This is recorded in the
graph's `external_inputs` metadata. Unnamed loops receive stable presentation
identifiers (`loop_1`, etc.) without altering the workflow template.

Long fan-out connections from the same source element to one destination task
share one routed trunk, then split at a marked junction near their destinations.
Different source elements are never merged into that trunk; each branch still
records its original source and target. Independent long routes get separate
lanes between the task labels and element space. Junction dots denote real
shared sources, while crossing gaps distinguish unrelated paths.

Hovering or focusing a task highlights its incoming/outgoing dependency routes
and dims unrelated routes within that diagram. This uses CSS `:has()` in current
browsers, with no JavaScript; browsers without it retain the normal diagram and
task links. Loop-return arrows remain visible as separate control-flow context.

The ROM training-data diagram is exported with `--only generate_ROM_training_data`
for an explicit three-load, two-microstructure scenario. Its posterior sampler
needs numeric rows during template construction, so only this case uses six
private rows repeating the template defaults. Sampling/nesting declarations are
unchanged. The shape-only assumption and variable bindings are recorded in graph
JSON and stated on the page. These values are not posterior samples, are never
submitted to scientific tasks, and are not distributed as replacement input data.
The actual experimental and posterior files are neither downloaded nor read.

The shared renderer is `hpcflow.sdk.diagrams`, with automatic row placement in
`hpcflow.sdk.diagram_layout`. The docs module is a Sphinx/snapshot adapter; it
imports no workflow engine or scientific dependencies to render pinned graphs.
The CP fitting and ROM diagrams now use automatic layout without routing or
position hints. The layout favours clear vertical trunks, shifts whole rows to
avoid markers and fan-out branches, and keeps remaining long routes separate.
This deterministic heuristic is not a global crossing-minimisation guarantee.

A presentation file can override `long_connection_routes` with `centre` or
`gutter`. The renderer rejects centre routes that still pass through an
intermediate visible element after row placement. Dependency data remain unchanged.

Use `task_x_offsets` to shift a task's entire element row horizontally, in SVG
units, without moving its label or changing element identities. An explicit
offset locks that row, including zero, while other rows can move automatically.
`centre` follows the source element's centre, including its offset.
Offsets must keep element centres within the diagram area (420 to 699).

The feature guide `user-guide/features/workflow-diagrams` documents the public
`render_template`, `render_workflow`, `write_workflow_diagram`, `graph_from_workflow`
and `render_svg` functions and `python -m hpcflow.sdk.diagrams` command. These use
ordinary app templates and persisted workflows; no demo names, repository
snapshots or MatFlow schema bundle are required.
