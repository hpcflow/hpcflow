# Environment provisioning handoff — 14 December 2026

This is the continuation document for the local HPCFlow, MatFlow, documentation
and site-profile work. Read the current checkpoint first; dated implementation
notes below preserve earlier development states. The root `HANDOFF.txt` covers
an unrelated feature and is unchanged.

## Commit/push checkpoint

The user requested committing and pushing **all** outstanding changes in the
four working trees, including their existing local-development edits. Targets:

- HPCFlow `feat/environment-provisioning` -> `hpcflow/hpcflow`.
- MatFlow `feat/environment-provisioning` -> `hpcflow/matflow`.
- HPCFlow docs worktree `docs/documentation-prototype` -> `hpcflow/hpcflow`.
- Standalone `matflow-sites` `main` -> `https://github.com/hpcflow/matflow-sites.git`.
  The remote was explicitly supplied by the user and configured as `origin`.

These checkpoint commits supersede historical statements below that work is
uncommitted or that matflow-sites has no remote. Consult the branch tips and Git
status for exact hashes/push status. Nothing is being merged into develop/main
in the application repositories. The old matflow-configs repository is unchanged.

Related checkpoint commits: MatFlow `2f9c8bb3658fda20044adf32473599e0b5559617`
and matflow-sites `1559979b9f14b23c978940d3c112eb0dfc92869e`. The SDK/docs commits
contain these handoffs; use their branch logs for their own checkpoint hashes.

Important outstanding integration/release blockers preserved in this checkpoint:

1. Resolved (follow-up): MatFlow now depends on
   `hpcflow = {git = "https://github.com/hpcflow/hpcflow.git", branch = "feat/environment-provisioning"}`;
   `poetry.lock` pins the commit. After pushing new SDK commits, run
   `poetry update hpcflow` in MatFlow to move the pin. For local development,
   editable-install the sibling checkout over it (`pip install --no-deps -e ../hpcflow`).
   MatFlow cannot be published to PyPI with a Git dependency: release the SDK
   first, then `bump-downstream.yml` (`poetry add hpcflow@VERSION`) replaces it.
   Note that the SDK branch still reports version 0.5.0; without `--wheel`,
   provisioning would fetch the different published 0.5.0 wheel from PyPI.
2. Updated (follow-up): MatFlow demo CI and release validation provision DAMASK
   and its parser with `matflow env provision`, then pass the registered source
   file to the scientific test via `--with-env-source`. The retired-command
   fallback and the intermediate `--provision-damask` pytest option are gone.
   Repeat-provisioning checks belong in the SDK suite, not in MatFlow's tests.
   Demo CI builds an HPCFlow wheel from the locked Git commit or the manual
   `hpcflow-ref` input. Windows CLI provisioning with editable checkouts and
   the DAMASK stress-strain regression passed; not yet run on GitHub.
3. Resolved (follow-up): MatFlow's DAMASK Docker policy now expands
   `MATFLOW_RUN_NUM_THREADS` in submitted Bash/PowerShell commands, with a
   runtime fallback and host-side readiness default of `OMP_NUM_THREADS=1`.
   Explicit catalogue environment values remain authoritative. The SDK's
   generic Docker policy is unchanged.

Latest completed verification: 290 SDK tests (four skips), 35 focused MatFlow
unit tests (two native skips), SDK mypy 321 files, focused MatFlow mypy, three
Sphinx sites/138 local HTML checks/36 docs tests, and 18 matflow-sites tests.
Windows native Gmsh and Exodus integration probes passed earlier. Cluster and
release/native scientific limitations below remain open. Do not interpret this
checkpoint as a production release or complete CI validation.

Latest DAMASK thread-policy follow-up: the SDK Docker renderer expands declared
workflow-shell variables at execution while readiness uses the static fallback.
MatFlow maps `MATFLOW_RUN_NUM_THREADS` to OpenMP, defaults to one thread when the
allocation is absent, and permits explicit catalogue environment overrides.
Validation: 21 SDK Docker tests, 10 MatFlow policy tests, a real CLI-provisioned
DAMASK demo (one passed, two skipped), and SDK mypy on 321 files passed. Focused
MatFlow mypy passed with `import-untyped` disabled because the configured
environment lacks psutil stubs; GitHub CI has not yet run.

## Latest follow-up: all-python, use-current and Python 3.13 locks

The separate MatFlow `python-suite.yaml` selection has been removed. Use
`matflow env provision --all-python` for the catalogue defaults or positional
names and specifiers for an explicit subset. MatFlow's UV README now documents
how to regenerate and review locks when adding environments, dependencies or
interpreter support. References to the built-in manifest below are historical.

`env provision` gained `--all-python` and `--use-current`:

- `--all-python` selects every catalogue environment whose preferred
  implementation class sets `python_only` (UV; `UVProvisioner` subclasses must
  opt in, so DREAM.3D is excluded). It replaces the old `setup python-all`
  (MatFlow's migration errors now point to it). Environments are grouped into
  the fewest installations whose locks agree on every shared package for the
  target interpreter (`_minimal_partition`, exact). Each group gets a merged,
  hash-unioned lock; groups of identical fingerprints keep their original
  installation. Plans report `shared_by`. On 3.12 the default roles would
  require two groups (DefDAP's pandas 3.0.6 vs DAMASK 3.1.0's 2.3.3).
- `--use-current` runs `uv pip install --require-hashes` into the active venv or
  conda env (refuses base interpreters and frozen builds), skips application
  wheels, then `pip check` and normal verification (`status: installed-current`).
  With named environments the locks must not conflict; with `--all-python` the
  largest compatible group uses the current env and the rest are managed.
- UV implementations accept `python_versions` (major.minor list, must include
  `python`'s); `--use-current` requires the active version to be listed. Lock
  compatibility is evaluated with `packaging` markers (new SDK dependency).

MatFlow's uv project now has `requires-python = ">=3.12,<3.14"`. All exports keep
identical 3.12 pins; 3.13 forks NumPy 2.5.5/numcodecs 0.13.1 (and pandas 2.3.3 for
DefDAP/legacy parsers). DAMASK 3.0.0a7/a3 parser installations are 3.12-only
(they need NumPy < 2). Managed installations now default to CPython 3.13.18 (the
catalogue `python` field), with 3.12.12 only for the a7/a3 parsers; all 3.13 pins
have Windows x64 and Linux glibc 2.28 wheels. Managed `--all-python` therefore
creates one shared 3.13 installation (verified by a real Windows install with
editable checkouts). There is no per-command `--python` override.

Validation: 86 SDK provisioning tests, SDK mypy 321 files, MatFlow provisioning
and legacy tests, dry-runs on 3.12 (managed) and 3.13 (current), and a real
`--all-python --use-current` install of all seven roles into a throwaway Windows
3.13 venv (single shared group, all verified). Windows `uv pip install` into the
running environment could fail if it must replace loaded DLLs; not observed.

## Earlier follow-up: catalogue defaults and provisioning discovery

User reported 1581/1650 credits used and requested bounded work plus updated
handoffs. Implemented the agreed CLI design in SDK `cli.py`:

- `env provision NAME [NAME ...]`: positional environment names; built-in
  catalogue is the default. Repeated `--name` still adds names.
- `--source FILE_OR_URL`: catalogue/selection source, including builtin URIs.
  **Old positional manifest arguments must be migrated.** Python suite command
  is now `matflow env provision --source builtin://python-suite.yaml --all`.
- `--all`: explicit whole-source selection; incompatible with names. All plans
  resolve before any install. Missing variables now produce a clean provisioning
  error instead of leaking `MissingVariableSubstitutionError`/KeyError.
- `--show`: metadata table with names, variants, defaults and methods. Other-host
  methods are starred. Does not prepare recipes, require installation paths,
  read locks, run runtime checks or bootstrap UV. Can filter by positional names.
- `--info [--root PATH]`: JSON storage/tool/cache locations for this host/root;
  prior registrations may reference other roots. Does not create managed storage.
- Bare invocation prints help. Discovery modes reject provisioning-only options.

SDK `environments/catalogue.py` now shares source/selection loading and exposes
`describe_catalogue`/`provisioning_info`. Variant lists may tag exactly one entry
`default: true`; boolean validation rejects malformed tags and duplicate defaults.
No constraints -> unique entry or explicit default. Explicit/partial specifiers
do not silently fall back to a default. Selection metadata is removed before
implementation identity/fingerprinting. Default preference is never computed by
version ordering or used to bypass platform eligibility. Marked MatFlow's DAMASK
solver/parser 3.1.0 entries as defaults. Python suite remains explicitly pinned.

New SDK regression file `test_provisioning_choices.py` covers defaults, malformed
tags, explicit/partial selection, source manifests, stable fingerprints, CLI
names/aliases/all, read-only discovery with missing locks and no partial install
on a missing variable. Updated existing CLI tests to explicit source syntax.
MatFlow adds a built-in discovery/default test. Updated migration error strings,
UV README, shared next-docs and SDK developer notes to use the new syntax.

Validation: 290 focused SDK tests passed (four skips), full SDK mypy passed 321
files, 35 MatFlow tests passed (two native integration skips), and focused MatFlow
mypy passed. Verified `--show`, `--info --root` and `damask_env --dry-run` using the
user's exact installed Poetry console script/interpreter; default version was
3.1.0. Evidence logs `D:/scratch/hpcflow-workflows/provisioning-choices-*`.
No reinstall is required for the editable checkout. All changes are uncommitted.
This section overrides earlier CLI syntax/default-selection notes below.

Final docs verification: three sites built, 138 HTML files passed local checks,
and 36 docs tests passed after snapshot regeneration. The restricted standalone
matflow-sites catalogue schema was not expanded: its current single-variant
UV/import profiles need no default tags. Extend that schema/validator before
introducing multi-variant defaults in site-owned catalogues. Runtime SDK/default
support and application-owned catalogues are covered by this change.

## Earlier follow-up: all Python roles provisionable

Console-entry correction after this follow-up: `pyproject.toml` still declares
`matflow.cli:cli`. The CLI cleanup had accidentally removed that module export;
`matflow/cli.py` now restores `cli = mf.app.cli` after extension registration.
A regression loads the installed distribution's console entry point and invokes
`env provision --help`, rather than testing only `python -m matflow.cli` or the
app object. Ten focused CLI/retirement tests and mypy on both changed files passed.
No reinstall should be required for an editable checkout. Keep this export when
refactoring CLI registration again.

The remaining Python-all gap is now closed. MatFlow's built-in catalogue adds
`sklearn_env` (scikit-learn 1.10.0, sharing `matflow-python` with `python_env`),
`gmsh_env` (4.15.2), and `moose_processing_env` (PyVista 0.49.3, selected with
`pyvista_version`). The base lock already includes scikit-learn; its import
checks now include `sklearn.gaussian_process` and `skops.io`. New extras and
hashed exports `uv/gmsh.txt` and `uv/moose-processing.txt` are maintained alongside
the original six by `tools/update_environment_locks.py` using UV 0.13.14.

`matflow/data/environments/python-suite.yaml` explicitly selects seven roles:
Python, scikit-learn, Gmsh, MOOSE processing, DAMASK parser stack 3.1.0, Formable
0.1.22 and DefDAP 1.3.1. Invoke `matflow env provision builtin://python-suite.yaml`,
optionally with `--dry-run`, repeated `--name`, editables or candidate wheels.
It does not install native solvers or DREAM.3D. Python-all's API and CLI now raise
migration errors; only MOOSE's legacy configurator remains active. Earlier notes
that Python-all is active are historical.

The new `matflow/tests/test_python_environment_suite.py` checks offline selection,
locks, imports and installation reuse between the base/sklearn roles. Two opt-in
integration tests use `--integration --configure-python-env
--provision-python-suite`, existing repeated `--editable`/`--wheel` options and
`--provisioning-root`. They provision each new scientific environment twice,
check verified reuse/fingerprints, then run managed Python to mesh a rectangle
with Gmsh or write/parse synthetic tetrahedral Exodus geometry through MatFlow's
actual parser. Neither renderer nor Proteus is launched. Do not replace these
with a maintained standalone runner script.

Validation: 33 focused unit tests passed (two native tests skipped by default),
two native integration tests passed (three unit tests deselected by marker), and
seven changed Python files passed mypy. Real Windows installs/import checks and
native operations passed. Both new locks passed Linux x64/glibc 2.28 wheel-only
resolution with hashes and no source builds; Linux native/shared-library runtime
validation is outstanding. The existing base scientific dependency versions were
retained by UV while resolving the added extras.

Documentation verification after the update: all three Sphinx sites built,
138 HTML files passed local link/asset checks, and 36 documentation tests passed.

Scratch evidence/installations: `D:/scratch/hpcflow-workflows/python-suite-verification/`.
Its `results.json` records initial verified installs, `linux-*-wheels.log` records
cross-platform resolution, and `managed/` contains installations/cache. Pytest
integration reports are under `python-suite-integration-tests`. Keep caches
outside uploaded artifacts. Exploratory scratch scripts are not the maintained
test entry point. All source/docs changes remain uncommitted.

Next substantial gaps: a defined Proteus/MOOSE solver image/artifact and launch
policy, plus native/site-managed checks on actual clusters. Do not pick an
arbitrary Proteus image or claim post-processing validation establishes solver
correctness.

## Current status: configurators retired

Latest user request: remove configurators covered by provisioning, retaining
method names as actionable errors. `env_configure_dream3d`, `env_configure_matlab`
and `env_configure_damask` now have their original public signatures but only
raise `NotImplementedError`. The duplicate DREAM.3D construction and DAMASK
adapter/load/build logic has been deleted. MATLAB command construction remains
solely in the provisioner. MOOSE and Python-all still work; their complete
provisioning definitions are not ready. SDK `env setup python` remains available.

Retired CLI command names remain migration-only tombstones: old arguments are
accepted without checking paths, and errors point to provisioning without a
traceback or environment save. Helpers no longer retain mutable-tag or archive
side effects. Managed registry sources require digests; local artifacts have the
documented alternatives. The SDK Docker renderer now separately supports
application-declared workflow-shell variables, keeping static values for
readiness checks. MatFlow's DAMASK provisioner uses this for OpenMP thread
selection; managed execution still never pulls at job/submission-check time.

MatFlow regression tests now assert migration errors/no side effects instead of
legacy-definition parity, and MATLAB tests cover the provisioner directly.
Shared next-docs and generated snapshot describe retired methods. All changes
are uncommitted. Earlier sections below are historical where they describe
active adapters or mutable-tag legacy operation.

Retirement validation: 281 SDK tests passed with four skips, 28 focused MatFlow
tests passed, full SDK mypy passed 320 files, focused MatFlow mypy passed six
files, and all three documentation sites plus 36 documentation tests passed.
CLI tests explicitly pass their isolated config directory/key so migration
checks cannot reload a persistent user configuration. No commits or pushes.

## User goals and constraints

### Follow-up: local container sources and DAMASK command migration

This later update supersedes earlier gaps listed below. Docker supports a local
`archive` source in Docker-save format, optionally selected by `archive.image`.
`container_sources.py` pins its file hash, reads `manifest.json` without extraction
and derives the immutable image configuration ID. Runtime checks need no archive
once the image is loaded. Managed Docker still rejects mutable registry tags.

Apptainer/Singularity now accept exactly one of a registry `image`, existing local
`sif` or single-image Docker `archive`. Existing SIFs are copied to managed storage,
verified before publication and reused independently of the original. Archive
conversion uses documented `docker-archive:PATH`; source hashes are checked around
conversion and the output receives its own hash/readiness check. No load/pull/build
is permitted in submission checks. `engine` supports custom executable paths.

`env_configure_damask` now calls common launch/load/build command builders. It
retains legacy direct archive side effects, 1–100 core definition and mutable-tag
behaviour, without managed records. Runtime thread expansion is explicit for the
legacy adapter. The managed DAMASK policy also expands the workflow thread count,
using 1 as the readiness and missing-allocation default. Managed sources and
default core/thread choices remain explicit catalogue policy. MOOSE is still an
independent legacy implementation to migrate.

Docker and Apptainer base policy versions are 2; MatFlow's DAMASK Docker class
policy version is now 3. Older saved environments need reprovisioning/fresh
submissions. No
compatibility shim was added. New source helpers/tests live under the SDK's
`environments/provisioners/container_sources.py` and
`tests/unit/test_container_sources.py`. Native Linux build/execution and real Docker
archive loading have mocked coverage, not a successful native validation claim.
Final validation passed 281 SDK tests (four skips), including catalogue/registration
round trips, and 28 MatFlow tests. Full SDK mypy passed 320 files; the three changed
MatFlow Python files passed focused mypy. All three docs sites built, 138 HTML files
passed local link/asset checks and 36 documentation tests passed. Native Linux
conversion and real Docker archive loading were not performed. Changes are uncommitted.

Test harness note: invoke broad CLI/submission pytest checks from a real script
or `python -m pytest`; using Python stdin breaks invocation-script discovery in
tests that reload configuration. Scope `PSExecutionPolicyPreference=Bypass` to
the test process for PowerShell transport tests; do not change machine policy.

### Follow-up: MATLAB/MTEX migration completed

The subsequent `env_configure_*` continuation added `MatlabProvisioner` in
MatFlow's existing `environments/provisioners.py`, registered as `matlab-existing`
with method `existing`. Built-in `matlab_env` accepts `matlab_path` with
`mtex_path`, or `matlab_runtime_path` alone. No MATLAB installation/download or
licensed execution is performed. The old `env_configure_matlab` now warns and
delegates to the same `_build_matlab_environment` function; its own call remains
definition construction without registration or provisioning path validation.

Full MATLAB+MTEX exposes `run_mtex`; detected compiler availability adds
`compile_mtex`/`run_compiled_mtex`; Runtime exposes `run_precompiled_mtex`.
Provisioning normalizes/validates local paths and freezes compiler availability
in the definition. A compiler disappearing after planning fails registration.
It records `check: paths-only`, `runtime: unchecked`, and returns `verified: false`.
Submission checks remain explicitly unchecked. Existing software is not hashed,
copied or version-verified. Real MATLAB/compiler/MTEX execution is outstanding.

The Bash legacy compiler bug (converting Path to str before calling `is_file`)
is fixed, with executable/runtime quoting, Bash include arrays and space-safe
MTEX directory traversal. Related legacy CLI/path typing errors were corrected;
the earlier 16-error baseline below is historical, not the current result.
`matflow.cli` now passes `mf.app` to CLI registration and invokes `mf.app.cli`
explicitly, avoiding the module/app ambiguity.

Latest validation: 23 focused MatFlow tests passed (including nine new
MATLAB cases), CLI MATLAB help worked, and mypy passed all five changed Python
files. Tests cover Bash/PowerShell definitions, optional compiler, Runtime-only,
missing paths, legacy parity, recorded unchecked status and registration reuse;
they never launch MATLAB. Shared docs describe the commands and limits.
MOOSE, Python-all and historical DAMASK container options remain to migrate.
All changes remain uncommitted on the existing branches. Later follow-up notes
here take precedence over the initial audit and validation history below.

- Make first-run configuration straightforward, repeatable and verifiable.
- Ultimately support `matflow setup cambridge-CSD3`, choosing appropriate
  environment implementations from site preferences.
- Support managed Python through a private, checksum-verified UV installation;
  Docker locally; Apptainer/Singularity on Linux HPC; and existing site software.
- Keep application policy customizable through registered provisioner classes.
- Keep MatFlow site data separate from HPCFlow. The new repository is
  `matflow-sites`; retain `matflow-configs` for older installations.
- Keep terminology and setup entry points consistent. Existing installations
  are a first-class use case, not a separate configuration architecture.
- User explicitly permits dropping compatibility with intermediate APIs from
  this development session. Established setup helpers still have capabilities
  that need migration before removal.
- User has limited credits remaining and requested a comprehensive handoff.
  Prefer focused changes and relevant checks over broad speculative refactors.
- Do not commit or push without a new request. Nothing in the latest turn was
  committed or pushed.

## Repository and branch map

| Checkout | Branch and starting HEAD before checkpoint | State |
| --- | --- | --- |
| `D:/projects/hpcflow` | `feat/environment-provisioning`, `60ba745c` | Substantial uncommitted SDK, tests, CI and documentation changes |
| `D:/projects/matflow` | `feat/environment-provisioning`, `8493bc6` | Substantial uncommitted application, data, tests and CI changes |
| `D:/scratch/hpcflow-workflows/provisioning-docs` | `docs/documentation-prototype`, `446a002b` | HPCFlow worktree holding canonical `docs-next`; uncommitted provisioning prose, SVG and snapshots |
| `D:/projects/matflow-sites` | `main`, `de54e0e` | Independent local Git repository; no remote; CSD3/CSF3 migrations uncommitted |

The main HPCFlow checkout's `docs-next` is not the canonical docs worktree.
Git diff statistics omit untracked directories: inspect `git status --short`
before staging. The deleted `sdk/env_impl` and `matflow/data/env_impl` files
are intentional renames/refactors, not accidental deletion.

Preserve user edits, particularly:

- MatFlow `matflow/data/workflows/tension_DAMASK_Al.yaml`.
- MatFlow `pyproject.toml` local SDK dependency `../hpcflow`, and `poetry.lock`.
- The user's DAMASK OpenMP policy is based on the workflow's
  `MATFLOW_RUN_NUM_THREADS`. Runtime expansion now preserves that policy while
  using 1 for readiness checks and as a missing-allocation fallback.

## Terminology and intended user paths

| Term | Meaning |
| --- | --- |
| Environment | Named execution interface: executable labels, setup commands, core ranges and specifiers |
| Installation | Concrete software, such as a Python virtual environment, image or existing distribution directory |
| Implementation | Recipe for providing an environment using particular installation and launch choices |
| Provisioner | Registered Python class applying an implementation |
| Catalogue | Available environment definitions, implementations, reusable installation definitions and referenced assets |
| Site profile | Scheduler/shell configuration plus environment selections and site launch policy |

Provisioning creates, reuses or connects to installations, then registers an
environment. Importing a recipe alone does not verify its native software.
The catalogue's `installations:` mapping contains reusable *definitions*, not
a list of installations already present on disk. Prefer "provisioner" to
"backend" in explanatory prose.

Recommended paths:

1. Supported cluster: `matflow setup SITE`. Until profiles are published and the
   remote source configured, export a local profile and use `--profile PATH`.
2. Individual local tool: `matflow env provision --name NAME`, with explicit
   version specifiers where ambiguous. `--dry-run` inspects resolution.
3. Existing DREAM.3D: same command, with `--var dream3d_source DIRECTORY`.
4. Site modules or existing SIF: site implementation describing those commands.
5. Development: repeat `--editable /path` for MatFlow, HPCFlow, Formable, etc.
6. Project-specific setup: a project catalogue; a custom provisioner only if
   declarative settings cannot express the behaviour.
7. Simple first-run Python demonstration: SDK `env setup python` registers the
   active interpreter; `env check python` checks it. This remains supported and
   does not claim to create a locked dependency set.

## Work completed in the latest turn

- Audited legacy MatFlow helpers in `matflow/environments/configuration.py`.
- Added `DeprecationWarning` and visible CLI migration guidance for overlapping
  DREAM.3D and DAMASK helpers/commands. Existing arguments, return values and
  construction behaviour remain intact; no hidden provisioning side effects.
- Added `matflow/tests/test_legacy_environment_setup.py` to verify callers still
  receive usable definitions and migration warnings.
- Kept MATLAB/MTEX, MOOSE and Python-all helpers pending capability migration.
- Updated shared next-docs with the setup decision table, file ownership,
  legacy migration guidance, provisioner/site-profile terminology and accurate
  existing-installation/verification semantics.
- Changed the MatFlow install environments page to point to that common guide.
- Corrected `matflow-configs` to `matflow-sites` in current explanatory prose
  and the SVG, while explaining that the old remote default has not changed.
- Corrected stale DREAM.3D prose claiming directory imports copy the distribution.
- Documented CSD3's distinct InfiniBand SIF implementation.
- Updated SDK developer documentation and generated the shared MatFlow snapshot.

This is a migration foundation, not removal of all legacy implementations.
Do not claim old helpers delegate to provisioners; they currently do not.

## SDK implementation map

`hpcflow/sdk/environments/` replaces `sdk/env_impl/`:

- `__init__.py`: `ProvisionPlan`, planning/applying plans, provisioning, site
  setup, resolution records and submission provenance support.
- `catalogue.py`: resource/relative source reads and catalogue resolution.
- `applications.py`: exact application/SDK wheel resolution and verification.
- `editable.py`: repeatable editable project metadata/source handling.
- `binaries.py`: checksum-pinned binary downloads, safe archive extraction,
  directory hashing and managed artifact helpers.
- `checks.py`: opt-in checks of saved submission environment definitions.
- `provisioners/base.py`, `registry.py`: common contract, identity and
  application-scoped registry.
- `provisioners/uv.py`: pinned private UV, locked Python dependencies,
  application wheels/editables, verification, shared application bases.
- `provisioners/docker.py`: pinned image, launch settings and readiness checks.
- `provisioners/apptainer.py`: Apptainer and Singularity implementations.
- `provisioners/imported.py`: existing recipe registration; no installation or
  native readiness check.

Class names include `EnvironmentProvisioner`, `UVProvisioner`,
`DockerProvisioner`, `ApptainerProvisioner`, `SingularityProvisioner` and
`ImportProvisioner`. `BaseApp.env_implementation_classes` remains the registry
argument name. YAML `type` selects explicitly registered classes; no arbitrary
Python import from YAML. Class identity and policy version affect records and
fingerprints. Old session identities intentionally require reprovisioning and a
fresh submission snapshot, rather than compatibility shims.

UV `base_installation` lets a site reuse a concrete application-owned UV
definition from `builtin://catalogue.yaml`. Site settings add setup and optional
native executables without copying scientific locks. Chained bases and custom
provisioner bases are rejected. `python_script` cannot be replaced by an extra
executable. Additional native commands are not independently runtime-verified.

## Application and release behaviour

MatFlow code lives together under `matflow/environments/`:

- `configuration.py`: retained legacy helpers.
- `provisioners.py`: application-specific DAMASK Docker and DREAM.3D classes.
  DREAM.3D was deliberately consolidated here; do not recreate `dream3d.py`.
- `__init__.py`: retained helper exports and migration guidance.

Built-in data is `matflow/data/environments/catalogue.yaml` plus `uv/` locks.
Its old `env_impl` names are intentionally gone. PyInstaller hooks include the
new package data.

Scientific locks exclude MatFlow/HPCFlow themselves. Provisioning installs exact
submitting versions using verified wheels, with versions and content hashes in
installation identity. Candidate releases support repeated `--wheel PATH`;
development supports repeated `--editable PATH`, inferred distribution names,
dependency checks and imported-source checks. Editable paths are mutable, not
archival reproduction. No dependency resolution is silently performed at runtime.

`tools/update_environment_locks.py`, MatFlow release/recovery workflows and SDK
downstream bump workflow carry release/candidate validation work. Review those
existing diffs before committing; this latest turn did not change their logic.
The existing demo regression suite is used for provisioning tests; avoid adding
a competing standalone test harness. Provisioned caches must not be uploaded as
pytest artifacts (this previously caused very large uploads).

## Verification and submission semantics

`go`, demo go and workflow submission accept `--check-envs`; Python supports
`workflow.submit(check_envs=True)` and `submission.check_environments()`.
Default remains opt-in. Checks use saved definitions and run before launching
jobs, including when other submission errors might otherwise be ignored.

- UV: Python, imports, application versions and editable locations.
- Docker: existing pinned local image and readiness command; no pulling.
- Apptainer/Singularity: existing SIF hash and readiness; no pulling/repair.
- DREAM.3D: distribution integrity, Python and an empty native pipeline.
- Imported native recipes: explicitly unchecked unless a supported check exists.

Checks execute on the submission host using its configured shell, not through
the scheduler on compute nodes. They do not establish MPI/multi-node readiness.
Never label a successful import as a successful solver check. Submission records
embed selected definitions; editable Git metadata refreshes without archiving
source changes. Replaying a saved resolution is future work.

Application-verified UV environments are bound to the exact MatFlow/HPCFlow
versions (both in the installation identity and in submission checks), so
upgrading MatFlow requires re-running `matflow env provision`. This is
intentional for now. Decoupling the application from provisioned environments
is planned future work and is out of scope for this branch. In-scope
improvements are implemented by the SDK commands `matflow env status` and
`matflow env clean`. Status compares saved verification versions with the
running application/SDK without executing probes and suggests a reprovision
command for stale registrations. Clean previews by default and requires
`--apply`; it only considers SDK resolution-recorded installations that are not
referenced by the current application's configuration. Check other configurations
before cleaning a shared provisioning root.

## DREAM.3D specifics and known issue

The final legacy distribution used is 6.5.171, supplied at
`C:/software/DREAM3D-6.5.171-Win64`. It is approximately 815 MiB. The vendor's
old public downloads no longer work; current legacy access is by request.
DREAM3D-NX is a separate successor, not a drop-in archive replacement.

Existing directories are hashed and reused **in place**. Archives are extracted
to managed storage; HTTPS archives require a supplied SHA-256. The provisioner
also creates managed Python preprocessing/parsing support.

On Windows, **never probe `--help` or `--version`**: PipelineRunner opens modal
Qt dialogs. Use an empty PipelineBuilder pipeline and check completion, with a
timeout/process-tree termination. `QT_QPA_PLATFORM=offscreen` is configured.
The supplied binary needs Windows 8 compatibility. `WIN8RTM` is applied only
to the native child through `__COMPAT_LAYER`, without modifying the registry.
Do not replace `subprocess.call` with Windows `os.execve`; that failed in testing.

Actual provisioning/reuse/check and the basic generation/parser task passed.
A two-task orientation regression passed the native steps but failed later on
a Windows parameter ZIP replacement/file-lock error. That storage issue remains
unresolved. Do not claim the entire scientific regression passes. Linux archive
execution is also untested. Diagnostics include:

- `D:/scratch/hpcflow-workflows/dream3d-real-workflow-fixed.log`
- `D:/scratch/hpcflow-workflows/dream3d-real-config/`
- `D:/scratch/hpcflow-workflows/dream3d-provisioning-result.json`

## Containers and cluster profiles

Generic Apptainer/Singularity provisioning supports Linux/Bash, same-host
architecture, digest-pinned OCI sources, managed SIF hashes, atomic installation,
module setup, binds, explicit commands or runscripts and readiness checks.
Actual Linux cluster execution is not yet validated.

The new `matflow-sites` repository has schemas, offline validator/exporter,
pytest tests, fixtures, a validation workflow and Apache-2.0 licensing. No remote
is configured. `tools/export_profile.py SITE` produces a flat profile plus
supporting YAML and provenance hashes under `build/SITE/` by default. It does
not change local MatFlow configuration. Site state remains draft, with no claimed
cluster validation date. Do not remove the old `matflow-configs` repository.

### Manchester CSF3

Migration source `hpcflow/matflow-configs` commit
`5615fdb2d5ea74e82395cac9afec8bdeae9f5774`. Root configuration and separate
environment file both matter. Scheduler policies/partitions and original launch
commands were preserved; empty reset lists were omitted. Quote `30:00` to avoid
PyYAML 1.1 sexagesimal parsing.

DREAM.3D and OpenFOAM use managed UV bases plus native module commands.
MATLAB/MTEX, VPSC, CIPHER and DAMASK remain imported native definitions.
No manually activated Python venv is required for the two UV-backed roles.

DAMASK uses the newer LightForm wiki instructions, not the old Singularity
recipe: `module purge`, module path
`/mnt/eps01-rds/Fonseca-Lightform/shared/software/modulefiles`,
`module load damask/3.0.2`, serial `DAMASK_grid`, and parallel
`mpirun -n $MATFLOW_RUN_NUM_CORES DAMASK_grid` for 2–168 cores. Source wiki commit
`7be3bb4286ac6d21b10534143a1579cc84b8649c`; fixtures retain provenance. Group
access, module conflicts, mesh/MPI compatibility and actual execution need testing.

### Cambridge CSD3

Uses the exact existing `cambridge-CSD3-damask.yaml` recipe from the above
matflow-configs commit: DAMASK 3.1.0, `site: cambridge-CSD3`, `build: ib`, module
initialization, `srun --mpi=pmix`, explicit MPI-rank count, `--cpus-per-task=1`,
`OMP_NUM_THREADS=$SLURM_CPUS_PER_TASK`, `UCX_TLS=^posix`, and Singularity exec.
Supported core selection in that recipe is 1–64.

Supply `--var sif_path /shared/path/damask-ib.sif`. This references an existing
InfiniBand SIF: it does not pull/build/copy/hash/verify that SIF. Do not substitute
the generic OCI container and assume MPI compatibility. Python and DAMASK parser
remain managed UV environments. Scheduler allocation/account/partition choices
and module/image availability need cluster validation.

## Validation evidence

Latest consolidation turn:

- 14 MatFlow tests passed: legacy setup, DREAM.3D provisioning and Apptainer
  catalogue tests, using the MatFlow pytest plugin.
- Three next-docs Sphinx sites built; 138 HTML files passed local asset/link/
  fragment checks; 36 documentation tests passed.
- Mypy on the four touched MatFlow Python files found **16 pre-existing errors**
  in `configuration.py` and `cli.py`. Committed baseline copies reproduce the
  same errors. Categories: MATLAB path narrowing, heterogeneous subprocess
  tuple typing, CLI Path/string mismatches, incorrect return annotation, and
  CLI module/app typing. No blanket ignores were added. Baseline copies are at
  `D:/scratch/hpcflow-workflows/environment-consolidation-baseline/`.

Immediately preceding CSD3 task:

- Both site profiles validate; all 18 site tests passed; mypy passed four files.
- Actual MatFlow dry-run resolved UV Python, imported DAMASK and UV parser;
  SIF variable substitution and 64/65-core selection boundaries passed offline.

Earlier implementation checks (not rerun for documentation-only changes):

- Focused SDK suite: 269 passed, four skipped; full SDK mypy passed 318 files.
- App class/DREAM.3D consolidation tests passed before this latest change.
- User reported the tension DAMASK demo ran successfully with default versions.
- No CSF3/CSD3 allocation or real Apptainer/Singularity run was performed here.

## Continuing efficiently

1. Review the four working trees and decide commit boundaries before staging.
   SDK infrastructure must be available before downstream application use.
   Keep unrelated user changes distinct. Review release templates and generated
   workflows together. Publishing `matflow-sites` remains a separate user action.
2. Audit helper capabilities before removing any: MATLAB executable/runtime and
   MTEX variants; MOOSE container options; DAMASK archive/custom launch options;
   Python-all role/dependency/version expectations. Add equivalent recipes or
   classes and behavioural tests. Then remove duplicate builders or keep thin
   adapters only where semantics can be preserved. No silent network side
   effects inside former definition-construction helpers.
3. Add explicit, declarative and safe readiness checks for existing/native
   installations. Define what runs locally versus through an allocation;
   never guess solver help flags, invoke production jobs or imply MPI validation.
4. Validate site profiles on their actual clusters, document required variables,
   permissions, storage, versions and launch checks, then publish and wire the
   new remote source. Do not switch old clients to an incompatible schema.
5. Resolve the Windows workflow ZIP replacement issue separately from DREAM.3D
   launch compatibility. Clean up the legacy typing errors as a separate
   bounded task.
6. Keep the setup decision table, terminology, diagram and examples synchronized.
   Avoid a second undocumented entry point for each newly supported package.

## Commands and local testing notes

Main Python: `D:/projects/hpcflow/.venv/Scripts/python.exe` (3.13).
Editable MatFlow/SDK runner:
`D:/scratch/hpcflow-workflows/provisioning-regression-check/runner/Scripts/python.exe`
(3.12). Set isolated `MATFLOW_CONFIG_DIR`/`HPCFLOW_CONFIG_DIR`; do not write user
configuration during tests. Set `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1` and load the
project plugin explicitly (`-p matflow.pytest_plugin` or
`-p hpcflow.pytest_plugin`). Integration tests require `--configure-python-env`.
Use unique scratch pytest basetemps: pytest clears them.

From the docs worktree:

```powershell
D:/projects/hpcflow/.venv/Scripts/python.exe docs-next/shared_docs.py
D:/projects/hpcflow/.venv/Scripts/python.exe docs-next/build.py
D:/projects/hpcflow/.venv/Scripts/python.exe -m unittest discover -s docs-next/tests -q
```

Canonical setup prose is `docs-next/shared/setup/`; regenerate MatFlow `_shared`
snapshots rather than editing them. Preview is `docs-next/_build/index.html`.

From matflow-sites, use the main Python for `tools/validate.py`,
`tools/export_profile.py SITE --output SCRATCH_PATH`, and plain pytest. This
repository intentionally has no MatFlow dependency in its offline CI tests.

Current write permissions cover HPCFlow and `D:/scratch/hpcflow-workflows`.
Writes in sibling MatFlow/matflow-sites require escalated tool execution.
Git ownership checks from Python subprocesses may need command-local
`git -c safe.directory=D:/projects/matflow ...`; do not change global Git policy.
Preserve LF text. Never recursively delete/move computed Windows paths without
checking their resolved absolute targets. Do not delete the user's DREAM.3D
distribution or large scratch installations just to save artifact size.
