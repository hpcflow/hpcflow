# Documentation restructure handoff — 14 December 2026

This document covers the HPCFlow/MatFlow documentation prototype and workflow
schematics. For environment provisioning implementation, repository state and
site profiles, also read `environment-provisioning-handoff-2026-12-14.md` in this
directory. This handoff does not replace the older, unrelated root `HANDOFF.txt`.

## Commit/push checkpoint

The user requested committing/pushing all outstanding provisioning and docs work.
Documentation source is committed on `docs/documentation-prototype` in the separate
worktree listed below; both handoffs live on HPCFlow's `feat/environment-provisioning`
branch. The docs README links to a permanent SDK commit containing these handoffs.
Use current branch logs for exact commit/push state. Historical uncommitted-state
notes below describe the development sequence, not the checkpoint's intended state.

The environment handoff now records two CI/release integration blockers discovered
while preparing the checkpoint: MatFlow's local sibling-path SDK dependency and
its demo-CI fallback calls to retired configurators. Those are preserved as part
of the user-requested complete snapshot. This docs checkpoint does not resolve
those application/CI integration issues or deploy production documentation.

## Where the work is

Latest discovery/default follow-up: shared provisioning docs now use positional
environment names, `--source` for manifest paths, explicit `--all`, read-only
`--show` and storage `--info`. They document per-variant boolean `default: true`,
explicit-specifier precedence and DAMASK/parser defaults of 3.1.0. Old positional
source snippets below are historical: the Python suite now runs as
`matflow env provision --source builtin://python-suite.yaml --all`. Snapshot and
MatFlow's UV README/migration messages are updated with this syntax. SDK default
selection never infers latest or silently skips required variables/platforms.
See the environment handoff for code, tests and Poetry entry-point validation.

Latest Python-suite follow-up: shared provisioning prose now documents
`builtin://python-suite.yaml`, selecting all seven Python roles explicitly. It
adds the scikit-learn role plus pinned Gmsh and PyVista/VTK post-processing recipes,
explains shared base installation reuse and the `pyvista_version` selector, and
separates Python tools from native solvers. Python-all's API/CLI are now retired;
only MOOSE remains an active MatFlow configurator. New native verification lives
in pytest, with the command documented in MatFlow's test README. Windows native
checks passed; Linux wheel resolution is not native execution. The downstream
shared snapshot is regenerated with the prose. Later status overrides historical
notes below. See the environment handoff for implementation and evidence paths.

Current update: DREAM.3D, MATLAB and DAMASK configurators have been retired.
Their Python names/signatures raise `NotImplementedError`; CLI names provide
migration errors without checking obsolete paths or saving configuration. Shared
setup prose now explains this, replacing earlier adapter/deprecation guidance.
MOOSE/Python-all and SDK active-Python registration remain. Mutable registry tags
must be replaced with digest-pinned images or supported local artifacts. The
historical continuation notes below do not override this current status.

Later container follow-up: shared provisioning prose now includes a local
container artifacts section, with a complete existing-SIF catalogue example,
Docker archive selection, archive-to-SIF conversion, custom engine paths and
verification/storage semantics. Managed registry images remain digest-pinned;
the DAMASK legacy helper now shares command builders but retains mutable-tag and
explicit archive side effects. Older statements about missing local container
support below are historical. See the environment handoff for current policy
versions and native-validation limits. Regenerate the downstream snapshot.

Follow-up after this document's initial creation: MATLAB/MTEX now has a built-in
`existing` provisioner and shared command builder, with the legacy helper as an
adapter. Shared provisioning prose documents full MATLAB/MTEX and Runtime-only
commands, optional compiler detection, and the distinction between filesystem
validation and runtime verification. MOOSE/Python-all still await migration.
The statement below that MATLAB/MTEX still needs capability migration is now
historical; consult the updated environment handoff for current implementation
and tests. The corresponding docs snapshot is regenerated with the changes.

The canonical documentation checkout is the HPCFlow Git worktree:

```text
D:/scratch/hpcflow-workflows/provisioning-docs
branch: docs/documentation-prototype
Baseline before checkpoint: 446a002b
```

All prototype source is under its `docs-next/` directory. Do not accidentally
edit ignored/generated `docs-next` files in `D:/projects/hpcflow` instead.
Both sites currently live in the HPCFlow repository; the MatFlow site has not
yet been moved into the sibling MatFlow repository. Existing documentation is
retained while the prototype develops. Production cutover has not happened.

The main HPCFlow and MatFlow checkouts are on `feat/environment-provisioning`.
Do not switch/reset those working trees to edit documentation: they contain
substantial uncommitted implementation and user edits. The separate docs
worktree exists to avoid that conflict.

At handoff the docs worktree has these uncommitted files:

- `docs-next/_static/environment-provisioning.svg`
- `docs-next/shared/setup/environment-terminology.rst.inc`
- `docs-next/shared/setup/provisioning.rst.inc`
- `docs-next/matflow/install/environments.rst`
- Corresponding generated `matflow/_shared/setup/` fragments and `lock.json`.

The two handoff documents themselves are in the main HPCFlow checkout and are
also uncommitted. Nothing was committed or pushed in the latest handoff work.
Check `git status --short` in each checkout before staging.

## Agreed information architecture

There are three independently built Sphinx/Furo sites: `hpcflow/`, `matflow/`
and `matflow-landing/`. Furo was chosen after the user suggested the pipx style.
The landing site is a separate starting point for MatFlow, with project,
installation, citation and community links; its final design remains reviewable.

Six distinct horizontal sections each supply their own left navigation:

1. Install & setup: installation, configuration prerequisites and verification.
2. User guide: Getting started, Features and Tutorials.
3. Tasks: individual schemas, grouped by objective and method.
4. Workflows: complete examples, grouped by theme.
5. Reference: precise component/API/CLI material.
6. Development: contributor and architecture material.

Keep Getting started and Tutorials. Getting started is a short first successful
run and links to setup as a prerequisite. Installation/setup owns detailed
options and troubleshooting. Features replaces the old how-to grouping and
stays expanded in the sidebar. Tutorials combine features into guided studies.

HPCFlow examples use simple/abstract workflows. MatFlow examples use materials
science context. Shared engine explanations must not force identical examples.
Do not introduce an example-only `run.py` entry point: readers use ordinary
application commands, copied demo bundles and output tables. Maintainer test
harnesses are separate from the distributed examples.

Tasks pages explain a schema's purpose, execution requirements, inputs/outputs,
type information and multiple parameterisations. Related methods are nested
under objectives, such as Generate volume element -> random Voronoi/DREAM.3D.
Workflow pages explain the complete scientific goal, task sequence, software
requirements, adaptations, expected outputs and limitations.

## Source and tooling map

| Path under `docs-next/` | Purpose |
| --- | --- |
| `common.py`, application `conf.py` | Common Sphinx/Furo configuration and sections |
| `section_navigation.py` | Section-specific sidebar, ordered from toctrees |
| `_templates/`, `_static/prototype.css` | Top navigation and presentation |
| `shared/` | Canonical shared RST fragments |
| `shared_docs.py` | Shared include extension, snapshot export and revision lock |
| `matflow/_shared/` | Generated, versioned downstream snapshot |
| `build.py` | Build all three sites; validate local links/assets |
| `check_links.py` | Local HTML/fragment/asset checking |
| `sync_teaching_examples.py`, `teaching-manifest.json` | Versioned simple demo bundles |
| `check_examples.py` | Execute documented CLI teaching cases in isolation |
| `source-manifest.json` | Gallery source revisions, hashes and local-change flags |
| `sync_task_catalogue.py`, `task_input_docs.py` | Curated production schema and parameter documentation export |
| `snapshot_workflow_diagrams.py` | Export selected gallery graphs through real SDK planning |
| `workflow_diagrams.py` | Sphinx/snapshot adapter for the shared renderer |
| `tests/` | Shared revision, navigation, snapshot, task and diagram checks |

Sidebar order previously changed between pages. The extension now derives it
from the toctree and refreshes all HTML navigation during incremental builds.
Do not restore per-page sidebar sorting. Add pages through the owning section's
toctree. Home/search use a short site menu. CSS widens the left sidebar and
retains mobile behaviour, dark/light mode and Furo search.

## Sharing documentation without patches

The chosen approach is explicit shared fragments plus application-owned examples,
not a Git patch series against HPCFlow docs. Use `shared-include` directives in
application pages. Shared references must resolve within both sites; keep the
common feature page paths aligned.

HPCFlow reads `shared/`; MatFlow reads committed `matflow/_shared/`. The latter's
`lock.json` pins a normalized content SHA-256 independent of package releases
and line-ending conversion. A missing/mismatched lock fails the build.

After editing shared prose, explicitly accept it downstream:

```powershell
python docs-next/shared_docs.py
python docs-next/build.py
python -m unittest discover -s docs-next/tests -q
```

Review both renderings and commit snapshot fragments and lock together. Never
hand-edit `_shared`. `HPCFLOW_DOCS_SHARED_ROOT` can temporarily point both builds
at canonical fragments for review without updating the downstream lock. Unset
that variable before checking the normal pinned build.

When moving MatFlow docs to its own repository, retain its pages, examples and
snapshot and arrange distribution/versioning of common build tooling. The export
script supports explicit `--source` and `--destination` paths. This split and
automated downstream updates remain future work.

## Examples, provenance and validation boundaries

Teaching demos are HPCFlow `numbers/` and MatFlow `elasticity/`. They use normal
demo copy/run commands and CLI output tables. `paired.yaml` and `combined.yaml`
are first-task replacement fragments, not standalone workflows. Downloads are
ZIPs of named demo directories containing YAML/scripts, with no launcher.

Refresh teaching snapshots deliberately, with matching application checkouts:

```powershell
python docs-next/sync_teaching_examples.py --hpcflow-repo PATH --matflow-repo PATH
python docs-next/check_examples.py
```

`check_examples.py --app hpcflow` or `--app matflow` selects one application.
It copies installed demos, checks their files, applies displayed edits, runs CLI
cases, checks tables/counts/results, and isolates configuration/caches/workflows.
It requires matching runnable application versions. These cases were exercised
earlier; they were not rerun merely to write this handoff.

Gallery snapshots and teaching snapshots are independently versioned. To refresh
the former use `python docs-next/build.py --refresh`, optionally supplying
`--hpcflow-repo` and `--matflow-repo`. This reads checkouts and updates snapshot
data/provenance, preserving authored pages. Review scientific explanations and
regenerate affected graph snapshots afterwards. Do not refresh automatically
during ordinary builds or replace intentionally pinned examples accidentally.

`source-manifest.json` currently contains per-workflow revision overrides for
CP fitting, ROM training data and DAMASK magnesium delayed-acceptance subset
simulation. Several gallery sources record local changes. Snapshots are not
evidence that every solver workflow has run successfully.

For task schemas, run `python docs-next/sync_task_catalogue.py --matflow-repo PATH`.
The curated manifest is `matflow/tasks/_sources/manifest.json`. Input panels use
exported Valida parameter trees, schema defaults, contextual example YAML and
`matflow/tasks/input-examples.yaml`. The maintainer refresh needs Valida; ordinary
builds consume exported content without importing MatFlow/Valida. Preserve the
distinction between formal parameter validation and teaching script contracts.

## Workflow schematics: user requirements and current behaviour

The user distinguishes **workflow diagrams** (task/element space and dependencies)
from future **dataflow diagrams** (scientific parameters, tasks and illustrations).
Current schematics implement the former. Rows follow template order, not elapsed
time. They use initial/first-available elements and symbolic loop returns, not
an expanded runtime timeline. Meta-task grouping remains incomplete.

Preserve these agreed presentation details:

- Uniform font sizes and element spacing across workflows; compact horizontal
  layout without a horizontal scrollbar or enlarged fonts for short examples.
- Task discs aligned with titles; chevrons immediately to the right of titles.
- No top "Workflow diagram"/"Initial..." headings within the SVG.
- Element numbers inside markers; centered ellipses; larger groups can show more
  representative markers, rather than every count looking identical.
- Transitive reduction removes dependency shortcuts for schematic clarity;
  complete dependencies remain in the graph JSON.
- Shared fan-out trunks represent the same source only. Junction dots mark real
  shared branches; crossing gaps distinguish unrelated paths.
- Automatic whole-row horizontal shifts and straight vertical trunks reduce
  crossings. Long connections may use gutter lanes. This is a deterministic
  heuristic, not guaranteed optimal graph layout.
- Nested loop labels must not overlap. Shading covers all elements with balanced
  padding, accounting for loop-return stroke width and space to the right.
- Iteration arrows align with element centres; loop labels can be friendly names.
- Subtle square hover shading applies only to task details, with padding beyond
  the small number disc. Connections and elements do not change on hover.
- Only task titles link to corresponding task docs; do not link the whole block.
- Clicking the task-details region/chevron expands explicit local inputs and
  sequences, with truncated values/full tooltips. No "defined inputs" label.
  Clicking a title follows its link without toggling the panel.
- Input expansion moves later rows, routes and loop boundaries coherently.
  Keyboard toggling, native links and site dark/light styling remain supported.

Some historical README text still claims hover highlights dependency routes.
The current renderer only shades task details; use the implementation and the
requirements above as authority when tidying that stale paragraph.

## Diagram architecture and programmatic use

The reusable implementation lives in the SDK, not solely in the docs:

- `hpcflow/sdk/diagrams.py`: graph extraction, transitive reduction, self-contained
  SVG rendering, public APIs and command-line entry point.
- `hpcflow/sdk/diagram_layout.py`: representative elements and deterministic layout.
- `hpcflow/sdk/data/workflow_diagrams.js`: expansion interactions, embedded into SVG.
- `hpcflow/tests/unit/test_diagrams.py`, `test_diagram_layout.py`: SDK coverage.

Public APIs: `graph_from_workflow`, `render_svg`, `render_workflow`,
`render_template` and `write_workflow_diagram`. Examples:

```python
from pathlib import Path
from hpcflow.sdk.diagrams import render_template, write_workflow_diagram

# template is a parsed HPCFlow or MatFlow WorkflowTemplate:
Path("workflow.svg").write_text(render_template(template), encoding="utf-8")
# workflow is an existing application Workflow:
write_workflow_diagram(workflow, "existing-workflow.svg")
```

```powershell
python -m hpcflow.sdk.diagrams workflow.yaml --app matflow -o workflow.svg
python -m hpcflow.sdk.diagrams PATH_TO_WORKFLOW --app matflow --workflow -o workflow.svg
```

Rendering a template plans a private temporary JSON workflow. Required files,
variables and components must exist, and normal template input evaluation can
occur; no task commands are submitted. Rendering persisted graph JSON is lighter
and independent of scientific planning dependencies.

The notebook's earlier FileNotFoundError came from copying a deleted temporary
demo source YAML during planning. `Workflow.from_template(copy_source_file=False)`
now prevents that copy for rendering. Do not reintroduce a requirement that parsed
demo templates retain their temporary YAML file. User notebook:
`C:/Users/adamj/OneDrive/code_dev/hpcflow/notebooks/docs.ipynb`.

Gallery graph export uses isolated configuration/runtime directories and pinned
schema/command definitions from the local MatFlow Git object database. It does
not run scientific tasks. Eleven curated cases are selected explicitly. Use:

```powershell
python docs-next/snapshot_workflow_diagrams.py --only tension_DAMASK_Al
python docs-next/build.py
```

Other case names include `lm_fit_toy_model`, `fit_single_crystal_parameters`,
`generate_ROM_training_data`, `subset_simulation_toy_model` and
`subset_simulation_DAMASK_Mg_DA`. Use `--matflow-repo PATH` when needed. Ordinary
workflows do not need to be added to this curated exporter to use the public API.

Pinned graphs/presentation files are under `workflows/_diagrams/` and its
`presentation/` subdirectory. Friendly labels and optional routing/row offsets
are separate from graph data; refresh preserves presentation files and rejects
invalid task/loop references. CP and ROM now use automatic layout without hints.
Optional `task_x_offsets` locks whole element rows; `long_connection_routes`
supports `centre`/`gutter`. Unsafe centre routes through markers are rejected.

The `workflow-diagram` Sphinx directive embeds SVG inline for native task links,
and also provides downloads. IDs are unique across multiple diagrams on a page.
The docs adapter checks source hashes and resolves appropriate task-page URLs;
undocumented schemas remain plain text. JavaScript is embedded for standalone
downloads; basic rendering/title links remain useful without it.

ROM uses shape-only private sampling rows while planning because its sampler
requires numeric data. These repeat defaults, are not real posterior samples,
are not submitted and are recorded as assumptions in graph metadata/on the page.
External experimental/demo inputs use symbolic private paths; they are not
silently downloaded. Do not present these diagram placeholders as scientific data.

## Latest environment documentation changes

Shared setup now defines environment, installation, implementation, provisioner,
catalogue and site profile; supplies a use-case decision table and file ownership;
and describes provisioning as creating or connecting to existing software.

DREAM.3D/DAMASK legacy helpers now warn and provide CLI migration guidance.
MATLAB/MTEX, MOOSE and Python-all still need capability migration. `env setup
python` remains the simple active-interpreter registration path. Imported native
recipes are not runtime-verified merely because setup succeeds.

The new standalone `D:/projects/matflow-sites` repo has no remote yet. Draft CSD3
and CSF3 profiles require export plus `setup --profile PATH`, actual cluster
validation and eventual publication. Do not imply the old remote default already
points there. CSD3 uses an existing InfiniBand SIF with PMIx/srun; CSF3 uses native
DAMASK module instructions. See the environment handoff for exact details.

## Build, preview and checks

From the docs worktree, Python 3.11+ with `docs-next/requirements.txt` installed:

```powershell
python docs-next/build.py
python -m unittest discover -s docs-next/tests -q
python -m http.server 8000 --bind 127.0.0.1 --directory docs-next/_build
```

Open `http://127.0.0.1:8000/` to choose a site. Serve the common root so landing
links work. Local HTML works for most content, but use HTTP for search/review.
The configured interpreter is `D:/projects/hpcflow/.venv/Scripts/python.exe`.

Latest verified results before this handoff: all three Sphinx sites built,
138 HTML files passed local link/fragment/asset checks, and 36 documentation
tests passed. Builds treat warnings as errors. No additional application runs
or builds were necessary for this Markdown-only handoff.

The preview workflow is `.github/workflows/docs-next.yml`. It uploads the
`documentation-prototype` artifact and separately executes HPCFlow teaching cases
against the revision pinned in `teaching-manifest.json`. CI rejects dirty teaching
source pins. MatFlow teaching checks require matching downstream dependencies and
can run locally. The workflow uses read-only permissions and **does not publish
a hosted PR URL**. Hosted previews were an original prerequisite but remain open.

## Remaining work and suggested order

1. Review and commit the outstanding shared environment prose, SVG, MatFlow page,
   snapshot and lock together. Keep implementation/release work on its branch.
2. Review live rendering at desktop/mobile widths and in both themes, especially
   long names, nested loops, multiple open input panels and link hit targets.
   Keep the latest subtle-hover requirements; remove stale README claims.
3. Expand remaining short Features pages using shared behaviour plus separate
   runnable application examples. Avoid duplicating engine explanations.
4. Grow the curated task catalogue and document additional task-title targets;
   do not link missing schema docs to vaguely related pages.
5. Validate solver-specific workflow pages with matching versions on appropriate
   systems. Distinguish inspected snapshots from executed examples and record
   prerequisites/results. Revisit shape-only diagram assumptions on refresh.
6. Migrate generated API/CLI/configuration/parameter reference generators; many
   prototype reference links intentionally still target existing documentation.
7. Configure hosted PR previews without touching the production docs domain.
8. Agree package/documentation compatibility, stable/latest version navigation,
   redirects, source ownership and the MatFlow repository split before cutover.
9. Treat scientific dataflow diagrams as a separate design task; preserve the
   reusable workflow-diagram API for non-demo workflows.

No production deployment, redirect change or domain switch is authorized merely
by the request to continue documentation. Read the existing README and actual
source/manifests when resuming; counts and snapshot revisions will evolve.
