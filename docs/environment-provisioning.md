# Environment provisioning

## Current CLI and catalogue selection

Environment names are positional: `matflow env provision gmsh`, or several
names. The source defaults to `builtin://catalogue.yaml`; custom file/URL/builtin
manifests use `--source`. Use `--all` explicitly for all selected entries.
**Environment-name compatibility:** MatFlow treats names such as `gmsh` and
`gmsh_env` as equivalent, including in existing task schemas, workflow specifiers,
and site selections. Newly provisioned definitions use the unsuffixed spelling.
If both spellings define the same environment and specifiers, resolve the
ambiguity before using or replacing it; different specifier variants remain
distinct. This compatibility is specific to MatFlow and does not change HPCFlow's
default name matching.
Bare invocation prints help; `--show` lists metadata choices without evaluating
recipes, reading locks or probing tools. `--info` reports this root's UV/tool/cache,
Python/SIF, registration and resolution paths without provisioning. Existing
saved registrations can reference other roots. `--name` remains an alias.
Provisioning shows a spinner in interactive terminals. On success, it reports the
number of environments and the log path, then shows a table with each environment's
specifiers, fingerprint, and outcome. Dry runs show a plan table instead. Installer
output is saved in a per-run file under `logs` in the provisioning root. The command
prints the log path even if provisioning fails. Use `--show-log` to stream the log
to stderr live, in place of the spinner, while still saving it.
Dry runs do not create logs. Add `--json` for the machine-readable summary on stdout,
including installation and resolution-record paths;
the log path and any streamed log text go to stderr. Custom provisioners should
use the common launcher for subprocesses whose output belongs in the log; output
captured and logged after a command finishes, such as Docker transfers, appears
only when that command ends.

### Keep multiple provisioning methods for one environment

Use `--with-method-specifier` to save the selected method as a `method`
specifier. This lets two methods coexist for the same name and version:

```console
matflow env provision python --method uv --with-method-specifier
matflow env provision python --method micromamba --with-method-specifier
```

`--method` selects the installer; `--with-method-specifier` also works without
`--method`, tagging the automatically selected method. The flag leaves existing
untagged definitions untouched and does not change the installation fingerprint.
The Python API equivalent is `with_method_specifier=True`.

When multiple definitions match and one has a method specifier, lookup does not
silently pick an untagged definition. To choose a tagged definition, add the
method to the task's environment specifiers in the workflow:

```yaml
tasks:
  - schema: my_task
    environments:
      python:
        method: micromamba
```

### Conda-compatible environments

The `micromamba` method installs an **explicit, platform-specific conda lock**
without solving at provisioning time. A custom catalogue can provide it alongside
other implementations:

```yaml
schema_version: 1
environments:
  analysis:
    implementations:
      micromamba:
        locks:
          linux-64: locks/conda-linux-64.lock
          win-64: locks/conda-win-64.lock
        requirements: locks/python-requirements.txt
        check_imports: [numpy]
        executables:
          - label: analysis_tool
            instances:
              - command: analysis-tool <<args>>
                num_cores: 1
                parallel_mode: null
```

Each referenced conda lock must contain `@EXPLICIT` followed by HTTPS or file
package URLs with MD5 hashes. It must include Python unless the implementation
sets `python_environment: false`. Micromamba verifies MD5
for explicit entries; SHA-256 fragments are rejected because micromamba does
not verify them in this format. MD5 is not collision-resistant. For example,
render per-platform explicit locks with
`conda-lock render --kind explicit` from a reviewed unified lock. Lock paths
are relative to the catalogue; only the current host's platform lock is read.
Unlisted platforms fail during planning, including `--dry-run`.

The optional `requirements` points to a self-contained, hashed requirements
lock, such as a UV export; the same file can be shared with a UV implementation.
The conda lock must then include `pip`, which installs the pinned wheels without
dependency resolution and checks the complete environment, so this method does
not need UV. Include all application dependencies in the conda and Python locks
together. Both lock contents contribute to the installation fingerprint.

A Python distribution in both locks (for example `packaging`, a dependency of
conda's `pip`) must have the same version in each. Before running pip, HPCFlow
compares the conda prefix's installed `.dist-info` metadata with the applicable
pins. A mismatch stops provisioning instead of letting pip replace a
conda-owned package; equal versions are left to conda. To fix a mismatch, add
the Python lock's version as an exact spec when resolving the conda lock.
Optional `check_commands` lists native commands and arguments to run after
activation when provisioning or checking the environment.

Set `python_environment: false` for a lock without Python, such as a Julia or
native-tool environment. Such an implementation cannot use `requirements`,
`check_imports`, `verify_application` or `--editable`; it provides no
`python_script` executable, and `check_commands` is its readiness check.
Subclasses can override `finish_prefix` to complete a newly created prefix
before checks, for example to install a language's own locked packages.

Run `matflow env provision analysis --source catalogue.yaml --method micromamba`.
Micromamba 2.10.0-0 is fetched from the official release on first use and
SHA-256 verified into the provisioning root, as UV is. No shell profile is
modified. Provide `--micromamba-executable PATH` for an existing compatible
binary (which must also be available to job hosts). After micromamba creates
the conda prefix, the prefix's pip installs matching MatFlow/HPCFlow wheels
without resolving their dependencies and verifies Python imports. Pip runs with
`--isolated`, so user pip configuration and `PIP_*` variables are ignored. Supply
candidate wheels with `--wheel` or development sources with `--editable`.
The lock must therefore already include the application dependencies and any
native packages; it is not an environment.yml and is not modified on reuse.
Native executable commands run after a local micromamba activation of the
managed prefix. MatFlow's catalogue includes micromamba alternatives for its
Python environments and selected DAMASK solvers.

One variant per name may have `default: true`. Unqualified selection uses it;
single variants need no tag. Explicit constraints remain authoritative and
ambiguous partial constraints still fail. Multiple defaults/non-boolean tags
are invalid. DAMASK and its parser explicitly default to 3.1.0. The resolver
never infers the newest release, and the selection tag does not affect the
fingerprint of an explicitly selected variant. `--all` preflights every selection
before installing; required local paths/variables are not silently skipped.

## Python role coverage

Use `matflow env provision --all-python --dry-run` to inspect the Python-only
environments and their default variants, then remove `--dry-run` to apply.
On Linux, MatFlow's built-in UV implementations require glibc 2.28 or newer.
Planning (including `--dry-run` and `--use-current`) stops before installation
if the provisioning host's glibc is older or cannot be identified. On a
cluster, also run `getconf GNU_LIBC_VERSION` on the compute nodes: the check
only sees the host running the provision command. Custom UV implementations
can declare their own minimum with `min_glibc: "2.28"` or omit the setting
for no check. The host check does not apply to Windows, macOS or container
implementations.
New Python-only roles are picked up automatically. Use positional names for a
subset and `--specifier KEY VALUE` to select a specific variant.
`python`/`sklearn` share the base installation (scikit-learn 1.10.0), while
Gmsh 4.15.2 and MOOSE processing via PyVista 0.49.3 have dedicated UV exports.
The latter uses `pyvista_version`, independently of the native solver version.
The current defaults also include DAMASK parser 3.1.0, Formable 0.1.22 and
DefDAP 1.3.1.

`env_configure_python_all` and `env setup python-all` now provide migration errors
pointing to `matflow env provision --all-python`, which provisions Python-only
environments (not DREAM.3D) using the fewest installations whose locks agree. Add `--use-current`
to install the locked dependencies into the active virtual/conda environment
(its Python version must be listed in each installation's `python_versions`);
conflicting groups are then provisioned as managed installations.
Only the native MOOSE/Proteus configurator remains active. See MatFlow's
[lock maintenance guide](https://github.com/hpcflow/matflow/blob/feat/environment-provisioning/matflow/data/environments/uv/README.md#maintain-the-locks)
for dependency, catalogue and interpreter changes. Windows provisioning/native checks
and Linux x64/glibc 2.28 wheel-only resolution passed. Opt-in native tests live in
MatFlow's pytest suite (`--integration --configure-python-env
--provision-python-suite`); they verify real Gmsh meshing and
synthetic Exodus parsing with the actual MatFlow script. Linux native execution
and Proteus solver provisioning remain outstanding.

## Current configurator retirement

`env_configure_dream3d`, `env_configure_matlab` and `env_configure_damask` now
retain only their signatures and raise `NotImplementedError` with migration
instructions. Their CLI commands display the same guidance and do not save or
launch anything. Use provisioning for these tools; use a pinned image or local
artifact instead of a mutable image name. MOOSE and SDK active-Python
registration remain available; Python-all is also retired as described above. Earlier adapter/deprecation descriptions below
record the migration history and no longer describe the retired entry points.

## Latest migration: local container sources and DAMASK

Common Docker implementations now accept `archive: {source: PATH, image: TAG}`
instead of registry `image`; `archive.image` is optional for single-image
Docker-save archives. Planning hashes the file and derives the immutable image
configuration ID from `manifest.json`. Provisioning loads only a missing image,
checks its ID/platform/readiness, and jobs execute by ID. Mutable registry tags
are still rejected in managed recipes. OCI-layout-only archives are not supported.

Apptainer/Singularity implementations select exactly one of `image`,
`sif: {source: PATH}`, or `archive: {source: PATH}`. Local SIFs are checksum-pinned
and copied into managed storage. Single-image Docker-save archives are converted
using `docker-archive:PATH`, with source checks before/after conversion. Both
paths retain the managed SIF hash and declared runtime-readiness check. Original
sources are not needed for submission checks; missing managed artifacts are
never loaded, pulled or rebuilt during those checks. Planning still requires
the supplied source. `engine` selects a custom runtime executable for commands
and provisioning; `run_args` remains the runtime-option escape hatch.

The legacy DAMASK helper now delegates launch/load/build command construction to
the common classes. Its old archive arguments still explicitly execute load/build,
and mutable image names still use Docker's missing-image pull behaviour; the helper
does not claim managed provisioning records/checks. This preserves its historical
use while giving new setups one catalogue-driven path. MOOSE remains to migrate.
Generic Docker, Apptainer/Singularity and MatFlow DAMASK Docker policy identities
were bumped to version 2; reprovision and create fresh submissions for old records.
Real Linux conversion/execution remains unvalidated. See the next-docs local
container section and dated handoffs for examples and test results.

## Latest migration: existing MATLAB/MTEX

MatFlow now registers `MatlabProvisioner` (`type: matlab-existing`, method
`existing`) and provides built-in `matlab_env`. Use
`matflow env provision matlab_env --var matlab_path PATH --var mtex_path PATH`,
or supply only `--var matlab_runtime_path PATH` for precompiled tools. This connects
existing licensed software; it does not download or launch MATLAB. Filesystem
checks and compiler availability are recorded, but the result is explicitly
`verified: false` and submission checks report it unchecked. Native runtime,
licensing and MTEX compatibility require separate execution validation.

The retained `env_configure_matlab` delegates to the same command builder and
warns towards provisioning. It still constructs only a definition. MOOSE and
Python-all migration remain outstanding; older audit notes below predate this
MATLAB consolidation. See the dated handoffs for current validation/state.

The `feat/environment-provisioning` branch adds a shared HPCFlow SDK foundation for
explicit environment setup. MatFlow receives the commands through its existing SDK
integration. Template loading, workflow creation and diagram rendering do not install
software.

## Commands

```console
matflow setup cambridge-CSD3 --dry-run
matflow setup cambridge-CSD3 --var account PROJECT --var sif_path /shared/damask.sif
matflow env provision --source provisioning/site.yaml --all --remote --dry-run
matflow env provision damask_parse_env --specifier version 3.0.0a7 --dry-run
```

With no source argument, `env provision` uses `builtin://catalogue.yaml` from the
application package. Use `--specifier KEY VALUE` with exactly one `--name` to select
a version. The Python API also accepts several environment requirements at once.
Ambiguous versions fail; selection never guesses the newest scientific software.

`setup` uses the application's site profile directory, if configured. A configured
`site_profiles_dir` overrides that default and can point at a local directory or an
fsspec URL; for example, set MatFlow to another immutable site release with
`matflow config set site_profiles_dir https://raw.githubusercontent.com/hpcflow/matflow-sites/v2026.12.1/sites`.
Run `matflow config unset site_profiles_dir` to restore MatFlow's pinned release.
The override affects `matflow setup`, not `remote_import_dir`.

Each nested profile includes `SITE/site.yaml` metadata. Setup checks its PEP 508
`requires` entries before planning or changing configuration. For GitHub raw profile
directories it resolves the tag or branch through the GitHub API and returns both the
reference and resolved commit SHA in its result (also shown in human-readable output).
Exported flat profiles can carry the same requirement and source revision fields.
`--profile` remains an explicit flat-profile override and takes precedence over this
setting.

Setup imports `SITE/config.yaml` and provisions the selections in sibling
`SITE/environments.yaml`.
Applications without a site profile directory still resolve `SITE.yaml` through
`remote_import_dir`, including its configuration override. Flat profiles can include
provisioning metadata in the same file. With provisioning configured, setup includes
the site selections plus the referenced catalogue's
Python-only suite. Explicit site selections take precedence by environment name,
and compatible Python locks share installations as with `env provision --all-python`.
`--profile FILE_OR_URL` permits a local site profile while developing
metadata. `--root PATH` selects a persistent installation directory accessible to compute
nodes. Registered executable paths are absolute, so choose this location before setup.
Use `--dry-run` to preview the site profile and selected environments without
changing configuration, installing software, or creating a log. Applying setup
saves a log under the provisioning root's `logs` directory and reports its path
even on failure. The spinner and log show each environment's position in the
plan, name, and provisioning method as setup starts applying it. Use `--show-log`
to stream the log to stderr instead of showing the spinner. Use `--json` for a
machine-readable summary on stdout; the log path is reported on stderr.

Python checks default to 120 seconds. If verification times out, retry with a longer
limit, for example
`matflow setup manchester-CSF3 --timeout 120 --show-log`. Both `setup` and
`env provision` accept `--timeout` in seconds. The limit applies
to each UV or micromamba Python probe, including shell setup and imports, not
to package installation. Changing it does not change the installation fingerprint.

**MatFlow now has a development catalogue with UV locks and pinned DAMASK Docker
images.** Its Python locks target MatFlow 0.6.0a11, HPCFlow 0.5.0 and Python 3.12/3.13;
managed installations use CPython 3.13.18 (3.12.12 for the legacy DAMASK parsers).
Site setup metadata and full workflow validation still need completing. Profiles
without a provisioning section import configuration only and report that explicitly.
Supported methods are UV, micromamba (for explicit platform locks), Docker,
Apptainer, Singularity and recipe import.

### Try a registered environment interactively

```console
matflow env list
matflow env repl 0
matflow env shell 0
matflow env repl -n python
matflow env repl -n julia -s version 1.13.4
matflow env shell -n julia -s version 1.13.4
```

`env repl` runs the selected environment's setup and its serial `repl` executable
in the current terminal. `env shell` instead opens an interactive Bash or
PowerShell session after applying that environment's setup; type `exit` to
return. Provisioned Python environments put their managed interpreter first on
`PATH`, so `python` resolves to the selected environment in that shell. This also
works for older registrations that recorded the verified Python interpreter but
did not set `PATH`. If the recorded interpreter is missing, repeat the original
provisioning command with `--replace`. Neither interactive command submits a job
or installs software.

Both commands select one environment by ID (from `env list`), name (`-n`), or
setup label (`-l`). With a name or label, repeat `-s KEY VALUE` to select a
variant, such as `-s method micromamba` for a registration created with
`--with-method-specifier`.

For an older registration without a `repl` executable, repeat the original
provisioning or Python setup command with `--replace`.

## Application-owned catalogues

By default an application ships these resources:

```text
matflow/data/environments/
  catalogue.yaml
  locks/damask-python-a7.txt
  locks/damask-python-a3.txt
  recipes/damask.yaml
```

`BaseApp(env_implementations_dir="data.environments")` configures the package-relative
directory. Assets are read with `importlib.resources`; no paths into temporary package
extraction directories are retained. Resource reads and provisioning from ZIP packages
are covered by tests. Applications building frozen executables must include this data
in their own PyInstaller hook (for example using
`collect_data_files("matflow.data.environments")`) and test the resulting executable.

Example catalogue structure; lock files require separate curation:

```yaml
schema_version: 1
installations:
  damask-python-a7:
    implementations:
      uv:
        python: "3.12.12"
        requirements: locks/damask-python-a7.txt
        verify_application: false
        check_imports: [damask, damask_parse]
        platforms: [linux-x86_64]
  damask-python-a3:
    implementations:
      uv:
        python: "3.12.12"
        requirements: locks/damask-python-a3.txt
        verify_application: false
        check_imports: [damask, damask_parse]
        platforms: [linux-x86_64]
environments:
  damask_parse_env:
    - specifiers: {version: 3.0.0a7}
      installation: damask-python-a7
    - specifiers: {version: 3.0.0a3}
      installation: damask-python-a3
  damask_python_env:
    specifiers: {version: 3.0.0a7}
    installation: damask-python-a7
```

Each name accepts one definition or a list of versioned definitions. Definitions may
reference a named installation or contain `implementations` inline. Multiple roles
can share a single installation; the two roles referencing `damask-python-a7` above
both export `python_script`. That does not make this Python installation a provider
of the external `damask_grid` executable.

Platform selectors accept existing `nt`/`posix`, OS names (`linux`, `darwin`, `windows`)
and OS/architecture pairs such as `linux-x86_64` or `darwin-aarch64`. A supported backend
must also match the host platform. Failure after selection does not trigger a silent
fallback to a different backend.

## Site policy

A site can select application-provided versions and implementations without copying
the application's dependencies. For example, ship this in `matflow-configs`:

```yaml
# provisioning/cambridge-CSD3.yaml
schema_version: 1
catalogue: builtin://catalogue.yaml
environments:
  damask_parse_env:
    specifiers: {version: 3.0.0a7}
    prefer: [uv]
    # Optional commands run for installation, verification and workflow execution.
    # setup: ["module load ..."]
  damask_env:
    site: cambridge-CSD3
    specifiers: {version: "3.1.0", build: ib}
    prefer: [import]
    implementations:
      import:
        source: installed-environments.yaml
```

The existing site profile retains its `invocation` and `config` sections and adds:

```yaml
provisioning:
  source: provisioning/cambridge-CSD3.yaml
  prefer: [uv, import]
```

Alternatively `provisioning.source` can directly reference `builtin://catalogue.yaml`,
with `provisioning.requirements` mapping environment names to required specifiers.
A selection manifest can reference a relative local/remote catalogue instead of the
built-in one. That is a replacement, not an extension: only definitions in the
referenced catalogue are available, and missing definitions do not fall back to the
built-in catalogue. A catalogue file beside a site profile is ignored unless the
selection manifest explicitly references it. To inherit built-in definitions and
add site-specific environments or implementations, reference
`builtin://catalogue.yaml` and declare the site additions in the selection manifest.
Catalogue chaining is deliberately unsupported. Site setup preserves previously
registered environment sources across repeat imports.

Site version constraints and explicit caller requirements must agree. A selection can
add implementations to a matching catalogue variant, or replace a method by supplying
its complete definition under the same method key. Other methods remain available.
Use `prefer` to choose among them. If the selection's specifiers match no variant, a
nonempty `implementations` mapping defines a site-only variant with those specifiers.
The same syntax defines a new environment name. None of these changes modifies the
referenced catalogue.
Shared setup commands affect installation identity; aliases with different site setup
therefore do not accidentally reuse the same installation.

Relative assets resolve against the file declaring the implementation: the catalogue
for inherited methods, and the selection manifest for site methods. `..` traversal
and absolute asset references are rejected. `--var KEY VALUE` uses existing variable
substitution; an unselected method's recipe and installer settings are not evaluated.

## UV provisioning and verification

The default UV binary is pinned under `ROOT/tools/uv/VERSION/PLATFORM`. Its official
release archive is SHA-256 checked before extracting only the executable. No shell
profile or PATH changes are made. `--uv-executable PATH` selects an existing matching
version instead. The version and checksums live in `sdk/environments/provisioners/uv.py` and
`sdk/data/uv_releases.json`.

UV creates a virtual environment and synchronises a self-contained hashed requirements
lock using `uv pip sync --require-hashes`. Requirement includes and index directives
are not supported. Lock generation is an explicit authoring step, for example:

```console
uv pip compile requirements.in --generate-hashes --output-file requirements.txt
```

Curate locks and pin exact Python patch versions for supported target platforms.
Loose interpreter selectors are accepted for development, but can resolve to different
Python patch versions; the verification report records the actual interpreter used. The experimental
`requirements_python.txt` pins versions but has no hashes and cannot be used unchanged.
This first implementation requires network access for uncached Python distributions
and wheels; artifact availability is still needed to recreate installations later.

### Lock and catalogue maintenance contract

Applications own their locks; the SDK only consumes them. Whatever tool an
application uses to generate them, a UV installation must satisfy these rules:

- **Lock content.** `requirements` is a flat, fully hashed requirements file
  covering third-party dependencies only. The application and HPCFlow are
  rejected if pinned in it; provisioning installs them separately at the
  submitting versions (or from `--wheel`/`--editable`). Locks may be universal:
  entries with environment markers (for example `python_full_version`) are
  evaluated for the target interpreter.
- **Interpreters.** `python` is the exact patch release for managed
  installations. Pin one that the SDK's pinned uv can install on every
  supported platform. `python_versions` lists every `major.minor` the lock was
  resolved and validated for; it must include the minor of `python`. It gates
  `--use-current` and does not affect installation identity. Without it, only
  the minor of `python` is supported.
- **Identity.** Installation fingerprints include the lock bytes, the `python`
  value, setup commands, implementation class/version, the uv version, and the
  application versions. Any lock or managed-interpreter change therefore creates a new
  installation instead of altering an existing one; repeat provisioning reuses
  unchanged installations.
- **Sharing.** `--all-python` groups environments whose locks select the same
  version of every common package for the target interpreter. Adding a role or
  changing a pin may change the number of groups; this is expected, not an
  error. A role that should never share must use a separate lock whose pins
  conflict, or a different implementation policy.
- **Discovery.** `--all-python` selects every environment whose preferred
  implementation class is Python-only, using its default variant. Adding a
  catalogue entry is sufficient; there is no separate list to update. Mark
  exactly one variant `default: true` when a name has several.

Procedure for each kind of change:

1. **Dependency of the application itself:** change the application's runtime
   requirements, reinstall it, regenerate every lock, then review and validate.
2. **Dependency of one environment:** change that environment's lock input,
   regenerate, and check other roles sharing the same lock still want it.
3. **New environment or variant:** reuse an existing installation if its lock
   already covers the stack. Otherwise add a lock and an `installations` entry
   with `requirements`, `python`, `python_versions` and `check_imports` for the
   modules its task scripts import, then reference it from `environments`.
4. **New Python minor version:** widen the lock's resolution range, regenerate,
   and add the minor to `python_versions` only for stacks verified on it. Move
   `python` to the new minor where every dependency supports it; keep the older
   pin, with a comment naming the blocker, where one does not.
5. **Validate before committing:** review the lock diffs for unintended churn,
   check each advertised platform has wheels, provision affected installations
   for real in a fresh `--root` (and with `--use-current` for non-default
   minors), run `--all-python --dry-run` to inspect grouping, and commit the
   lock inputs, generated locks and catalogue together.

MatFlow's commands and file layout for this procedure are in its
[UV lock README](https://github.com/hpcflow/matflow/blob/feat/environment-provisioning/matflow/data/environments/uv/README.md#maintain-the-locks).

`verify_application` defaults to `true`: verification imports the application and
HPCFlow and checks versions against the submitting installation. The lock must contain
those matching versions. For helper environments whose scripts do not import MatFlow,
set `verify_application: false`; verification checks the interpreter and `check_imports`
without requiring MatFlow/HPCFlow in that environment. Use this only when the scripts
actually support that separation.

Python verification uses the candidate's real setup and executable before
registering it. It runs on the current machine, not a compute node, and does not
verify external solvers.

The `import` backend registers an existing environment definition without
installing software or downloading containers. It reports `verified: false` by
default. A site maintainer can declare native readiness checks in the import
implementation:

```yaml
implementations:
  import:
    source: installed-environments.yaml
    check_commands:
      - argv: [DAMASK_grid, "--help"]
        validator: damask-version
```

`argv` is an argument vector, not a shell expression. The application registers
the named validator; MatFlow's `damask-version` validator parses the DAMASK banner
in stdout, compares the reported DAMASK version with the selected
environment's `version` specifier, and records PETSc and MPI versions when
present. The same check form works with imported and micromamba installations.
Docker and Apptainer definitions can instead set `verify_validator` alongside
their existing `verify_args`.

HPCFlow runs checks after environment setup in the configured Bash or PowerShell,
with a 120-second deadline including setup. A nonzero exit, timeout, missing
version, or mismatch prevents successful verification. Dry runs do not execute
checks. These probes run on the current machine, not through an allocation, and
do not establish MPI or scientific-execution readiness.

If a working installation reports an unexpected version, for example because a
locally compiled binary was built without updating its version string, pass
`--warn-on-validation-failure NAME` to `setup`, `env provision`, `go` or
`workflow submit` (where it requires environment checks to be enabled). Validator failures of that
environment are then reported as warnings, and the warnings are listed in the
provisioning result. Nonzero exits and timeouts still fail. The option is not
saved, so repeat it on each command that runs the check. The name may be given
with or without the application's environment-name suffix, e.g. `damask` or
`damask_env` in MatFlow:

```console
matflow setup CSF3 --warn-on-validation-failure damask
matflow go workflow.yaml --warn-on-validation-failure damask
```

### Staleness and cleanup

After upgrading the application or HPCFlow, use `matflow env status` to compare
the versions recorded by application-verified environments with the current
versions. This reads saved verification metadata only; it does not run imports or
modify environments. It prints a reprovision command for stale entries. Use
`--json` for machine-readable output. If provisioning originally used `--var`,
repeat those options; variable values are deliberately not stored. Older records
without both version values are reported as `unknown`.

Use `matflow env remove --all` to clear configured and provisioned environment
definitions stored in the active application configuration directory. The command
lists the files it will clear and asks for confirmation (default: no). It leaves
built-in definitions, files outside that directory, and installed software untouched.

`matflow env clean` previews unreferenced managed installations in the default
provisioning root. Supply `--root PATH` to inspect another root. It only considers
installations named in that root's resolution records, retains any prefix
referenced by the environments loaded from the current configuration, and leaves
unknown directories, UV tools, caches and downloaded application artifacts alone.
Nothing is deleted without the explicit `--apply` option:

```console
matflow env status
matflow env status --json
matflow env clean --root /shared/matflow/provisioning
matflow env clean --root /shared/matflow/provisioning --apply
matflow env clean --json
```

Cleanup can only see registrations in the current application's configuration.
Before applying it to a provisioning root shared with another application or
configuration directory, confirm that no other registration uses those paths.

## Docker images

Docker definitions require an immutable `repository@sha256:digest` image reference,
`platform` (`linux/amd64` or `linux/arm64`), an `executable` label and nonempty
`verify_args`. Optional `args` follow the image entrypoint. Provisioning requires
an installed client and running daemon; it does not install Docker. It reuses an
existing image or pulls the pinned digest, verifies its platform/digest and runs
the declared readiness check before registering the executable.

MatFlow's DAMASK solver images use `DAMASK_grid` as their entrypoint and
`--help` as the readiness check. MatFlow's `DamaskDockerProvisioner` is serial/single-core,
mounts the action's working directory at `/work`, disables networking and sets
`OMP_NUM_THREADS=1`. POSIX execution maps the host UID/GID to preserve output-file
ownership. Readiness does not prove a complete simulation or availability on
compute nodes. Docker must already be available in the invoking terminal; site
setup may need a different implementation on clusters that do not support Docker.

## Apptainer and Singularity on HPC

`ApptainerProvisioner` and `SingularityProvisioner` implement the `apptainer` and
`singularity` methods. Both require Linux, Bash, an installed engine supporting
`--no-eval`, and a host architecture matching the requested platform. The engine
is supplied by the site, often through an environment module; it is not vendored.

Provisioning pulls a digest-pinned OCI source into a managed SIF, runs its readiness
command and records the SIF SHA-256. Pulling from the same OCI source can produce
different SIF bytes on different installations; the OCI digest identifies the
source, while the recorded SIF checksum identifies this installation's artifact.
A repeated provision reuses the SIF after verifying its checksum. Missing,
modified or incomplete installations fail without silently replacing them.

```yaml
schema_version: 1
environments:
  solver_env:
    prefer: [apptainer]
    setup: ["module load apptainer"]
    implementations:
      apptainer:
        platforms: [linux]
        image: docker://example/solver@sha256:REPLACE_WITH_64_HEX_DIGEST
        platform: linux/amd64
        executable: solver
        command: ["/opt/solver"]
        verify_args: ["--help"]
        environment:
          OMP_NUM_THREADS: "1"
        binds: ["/shared/data:/data:ro"]
```

The illustrative digest above must be replaced with a real source digest. Omit
`command` to use the image runscript (`run`); supply a list to execute an explicit
program (`exec`). `args` are application arguments, while `run_args` are engine
options such as `--nv`. The defaults use `--cleanenv` and `--no-eval`, bind the
action's current directory to `/work`, and set that as the container working
directory. `cleanenv`, `mount_workdir`, and `workdir` are configurable. Other
site-default bind mounts still apply; this is not full filesystem isolation.
Application subclasses can override the runtime argument and environment hooks.

MatFlow's DAMASK catalogue offers both engines for all three solver versions:

```console
matflow env provision damask_env --specifier version 3.1.0 --method apptainer --root /shared/project/matflow-environments
```

Choose `--method singularity` when that is the command supplied by the site.
Docker remains MatFlow's default. A site selection manifest can set
`prefer: [apptainer]` and `setup: ["module load apptainer"]` on `damask_env`,
selecting the built-in recipe without copying image definitions. Setup commands
run during provisioning, readiness checks and workflow execution. Use the site's
actual module name; a complete CSD3 provisioning profile still needs validation.
Configure engine caches and temporary build space through site setup as needed.

Jobs execute only the local SIF. Its installation path must be accessible under
the same absolute path on every execution node; provisioning on a laptop and
copying a workflow is insufficient. `--check-envs` verifies the installed SIF
checksum and runs readiness locally, without pulling or repairing images.
Checks do not establish compute-node availability. The shipped DAMASK choices
are serial, single-threaded; MPI/multi-node launch policy requires further work.

Command semantics follow the [Apptainer OCI guide](https://apptainer.org/docs/user/latest/docker_and_oci.html)
and [SingularityCE exec documentation](https://docs.sylabs.io/guides/latest/user-guide/cli/singularity_exec.html).
Native execution has not yet been validated on a cluster; unit tests simulate
engine calls, including conversion failure, reuse and submission verification.

## Reuse, records and failures

A stable installation fingerprint is the first 20 lowercase hexadecimal characters
of the SHA-256 digest of a JSON identity record serialized with sorted keys. The record
includes:

- **Method and implementation:** the selected provisioning method, implementation
  class, and implementation version.
- **Definition:** the resolved implementation settings that affect the installation.
  For UV environments this includes the Python version and setup commands; requirements
  are represented by the lock digest below. Platform selectors and
  `python_versions` support metadata are not identity inputs.
- **Host:** the operating system and machine architecture.
- **Dependency lock:** the SHA-256 digest of the lock-file bytes, or `null` when the
  implementation has no lock.
- **Provisioning tool:** the pinned tool version, when applicable (for example, UV).
- **Application versions:** the HPCFlow and submitting-application versions when
  application verification is enabled; otherwise this field is `null`.
- **Application packages:** selected HPCFlow/application package identities when
  supplied. A PyPI package identity contains its canonical name, version and source;
  a wheel identity also contains the wheel's SHA-256 digest.
- **Editable sources:** for selected editable overrides, each package name and source
  path.

Fields that do not distinguish the installed contents are left out: environment names,
specifiers, source catalogue path, and UV's import-check and verification settings.
With `--all-python`, compatible environments can share one installation; its identity
uses the target Python version and the SHA-256 digest of the resolved combined lock,
along with the applicable non-lock identity fields. With `--use-current`, the active
interpreter path is also part of the identity, and application package identities are
omitted because those packages are already present in that environment.

Role names and specifiers are separate bindings, so identical installations can serve
several roles. `ROOT/envs/uv-FINGERPRINT` is independent of any one role name.
`env list` shows each registration's fingerprint in a `Fingerprint` column, and
`env show` includes it as a `fingerprint` row; both show `-` for environments that were
not provisioned.

Provisioned definitions, including those registered by the `import` method, are saved
in a generated registration file, normally `provisioned_envs.yaml` in the application
configuration directory. Hand-written definitions (for example from `env add`) stay in
`configured_envs.yaml`. The registration file tells the application how to select and
use each environment and stores its provisioning metadata, including the installation
fingerprint. It is not the catalogue or the installation itself. `env list` shows the
provisioning method (such as `uv`, `micromamba` or `import`) in the `Method` column,
which shows `-` for environments that were not provisioned. Run `env list --show-source`
to include the `Source` column. Rerunning setup for an unchanged import
registered by an earlier version moves it from `configured_envs.yaml` into
`provisioned_envs.yaml`.
To change a definition, update the provisioning inputs and rerun
`env provision --replace` rather than editing the generated file.

`env list` shows names without the application's environment-name suffix (such as
`_env`), because lookups treat both spellings as the same environment. If the stored
name uses the suffix, it follows in parentheses, for example `damask (damask_env)`.
Each environment has one row with comma-separated specifiers. Rows are sorted by
the suffix-free name, so old and new definitions of the same environment are listed
together for easier comparison.

Site manifests can set `site` alongside `specifiers`. It is stored as environment
metadata, not used to select a workflow environment. Run `env list --show-site`
to include the `Site` column. `env list --method uv` filters by the recorded
provisioning method; `env show`, `env info`, `env shell`, `env repl` and `env remove` also accept
`--method` as an alternative to `--label`. Setup labels remain visible in
`env show` and can be included in `env list` with `--show-label`.

Repeating a plan reuses its installation, verifies each requested binding and avoids
duplicate definitions. Changed definitions require `--replace`; the old installation
is retained. Unknown directories are never overwritten. A failed new installation
or verification removes only the newly created owned directory and registers nothing.
A failed check of a reused installation leaves it available to existing workflows.

Successful results include `resolution` and `resolution_file`. Resolution records under
`ROOT/resolutions` contain the selected role/specifiers, catalogue provenance, resolved
recipe, dependency-lock text and SHA-256, platform, UV version, installation location
and verification report. Different installation fingerprints retain separate records.
They can be archived with a workflow; automatic workflow binding, replay and record
attachment are **not yet implemented**. Requirements can currently be passed explicitly
to the provisioning API; automatic collection from task schemas is also future work.

Exclusive filesystem locks protect creation of each installation and UV binary. Site
setup is sequential rather than transactional across every environment: imported
configuration and earlier successful environments remain available for retry. Run one
setup per configuration at a time; cross-installation registry locking and garbage
collection are future work.

`--dry-run` reads metadata/locks and resolves selections without installing tools,
creating installation directories or changing configuration. It does not prove package
installability or validate scheduler settings.

## Editable applications for development and CI

Use an explicit editable override to test a working checkout while keeping the
locked third-party dependencies:

```console
matflow env provision damask_parse_env --specifier version 3.1.0 --editable . --editable ../hpcflow
```

Repeat `--editable PATH` for each local project, including dependencies such as
Formable. Distribution names are discovered from `[project].name` or
`[tool.poetry].name` in `pyproject.toml`, or `[metadata].name` in `setup.cfg`, with a literal `setup(name="...")` in
legacy `setup.py` files also supported.
Dynamic names without static metadata are rejected rather than executing a build
in a dry run. Names are normalized and conflicting checkouts for the same
distribution are rejected; argument order does not change installation identity.
Both `env provision` and `setup SITE` accept the option. It applies only to selected
UV implementations. A request without a UV implementation fails before config changes.

Editable mode gets its own installation fingerprint based on the resolved source
paths. It cannot reuse the ordinary locked installation. Switching a registered
environment between locked and editable definitions requires `--replace`, as with
other changes to a saved definition. An isolated CI configuration avoids conflicts.

The backend installs the hashed lock first, then installs the requested source
projects editable with `--no-deps`. It does not re-resolve runtime dependencies.
Build-system dependencies may still be downloaded into an isolated build environment;
this is explicitly a development mode, not a fully frozen application build.

After the override, `uv pip check` checks the installed dependency declarations.
Normal Python verification still runs. Additional checks verify that distribution
metadata marks each override as editable from the requested directory, that Python
actually imports its module from that directory, and that its application/SDK
version matches the submitting installation. Pointing at the wrong project, shadowing
the editable package on the import path, or introducing incompatible dependencies
fails before a new environment is registered. Update the dependency lock explicitly
when the checkout's requirements outgrow it; verification is not bypassed.

On repeat provisioning, the installation is reused but editable metadata is refreshed
and all checks run again. Source edits do not force a new installation directory.
Resolution records mark the installation `development: true` and its sources
`mutable: true`, recording their absolute paths, Git revisions and dirty status where
Git metadata is available. A dirty flag does not archive a patch or untracked files.
Records do not freeze the checkout: later edits can change existing workflow execution.
Use immutable application artifacts for archival reproducibility.

Python callers use `editable=[PATH, OTHER_PATH]`; source options are
resolved and shown by `dry_run=True` without building or installing either checkout.

### Submission provenance

The saved environment definition includes its provisioning record. Selecting it
for a submission copies the complete recipe, requirements lock, installation
fingerprint and provisioning-time verification into that submission's environment.
Access it through `workflow.submissions[index].environments.get(name=...).provisioning`.
The additional `submission` section records its capture time and refreshed Git
revision/dirty status for every editable source. Previous snapshots and configured
records remain unchanged. Ordinary unprovisioned environments have no such record.

Refreshing Git details is an observation, not another installation verification.
Source paths remain mutable; dirty/untracked file content is not archived, and
changes after submission can still affect execution. These records do not freeze
source code or make a local editable installation portable.

### Runtime Python inventories

Inventories are recorded by default, controlled by the `record_env_versions`
config item (default `true`). Override it per submission with
`workflow.add_submission(record_env_versions=False)` or
`--record-env-versions/--no-record-env-versions` on `go`, `demo-workflow go`
and `workflow add-submission`. At jobscript start,
each referenced environment with a `python_script` executable is probed once
using that executable after its setup commands. A single internal app command
runs the probes in separate shell processes so setup does not change the
jobscript's environment.
The inventory includes the interpreter path and version,
HPCFlow/MatFlow distribution versions when installed, and installed Python
distributions. Each probe has up to 120 seconds, including environment setup.
Failures and timeouts are recorded as unavailable and do not stop the workflow.

For Git installs, a distribution's `provenance` records the resolved
`commit_id` from its installation metadata (PEP 610), not the requested
branch or tag. For editable installs, it records the local checkout's current
`commit_id` and whether Git reports tracked or untracked changes (`dirty`).
These fields are `null` when Git cannot determine them. Packages without
installation origin metadata have no `provenance` field, while malformed origin
metadata is marked unknown. Source URLs and checkout paths are not stored in
this field.

Provenance participates in the inventory hash, so the same package version
at different commits produces different inventories. A dirty flag does not
capture the modified files or distinguish different edits at the same commit.

Only the saved inventory JSON files remain in `environment_versions` after
capture; the probe scripts and raw results are temporary. Inventories are
content-addressed and stored once per submission; jobscript
metadata associates each observation with its environment. Read them through
`workflow.submissions[index].environment_versions`, which returns distinct
`records` and `jobscripts` references. Ordinary submissions do not perform
probes or create inventory records.

Inspect them from the command line with `show-env-versions`:

```console
matflow workflow WORKFLOW_REF show-env-versions
matflow workflow WORKFLOW_REF show-env-versions --run-id 12 --package 'damask*,numpy'
matflow workflow WORKFLOW_REF show-env-versions --sub 0 --js 1 --env damask_parse --dists
matflow workflow WORKFLOW_REF show-env-versions --run-id 12 --check-provisioning --dists
matflow workflow WORKFLOW_REF show-env-versions --json
```

Without `--dists`, it prints one row per jobscript observation: status, Python
and application versions, distribution count, and inventory fingerprint.
`--dists` lists the distributions in each distinct selected inventory with
their source (`git`, `editable` with commit and dirty state). `--package`
filters those by comma-separated names or shell-style patterns, and implies
`--dists`. `--run-id` selects the observation for that run's environment in
the jobscript that ran it. The Python equivalent is
`workflow.show_environment_versions(...)`.

Add `--check-provisioning` to compare installed versions and editable source
revisions with the saved provisioning record. For isolated UV environments, the
comparison also reports distributions not listed in the lock or application
package records. This is a comparison with the saved recipe, not a byte-for-byte
snapshot from installation time: it does not identify when an extra package was
added, and environments without a complete recorded lock are reported as partial
or not comparable.

For an array jobscript, only array task 1 samples the environments, so array
size does not multiply probes or records. This is a sample from that task, not
proof that every array task or compute node has identical software. The feature
currently supports Bash, Windows PowerShell 5.1, and PowerShell 7 jobscript
shells, and requires a Python executable that accepts a script path.

### Using the existing demo test in CI

Use the MatFlow test suite's provisioning fixture once the runner has a
provisioning-capable SDK installed:

```bash
matflow test --demo-workflows --configure-python-env --provision-damask \
  --editable "$APP_CHECKOUT" --editable "$SDK_CHECKOUT"
```

The fixture provisions Docker DAMASK 3.1.0 and the matching parser, checks reuse,
and runs the existing scientific regression without duplicating its assertions.
The existing demo workflow offers an optional SDK ref for manual dispatch until
this SDK is available on the default dependency. Keep the separate MTEX setup.

## Application versions and release candidates

Application-aware UV environments use dependency-only locks. They must not contain
MatFlow or HPCFlow requirements. Provisioning binds the exact submitting application
and SDK versions, downloads their published universal wheels from PyPI, verifies
published SHA-256 hashes and wheel metadata, and installs them with `--no-deps`.
Both versions participate in installation identity. Wheel names, versions, sources
and actual checksums are retained in resolution records and submission snapshots.
Repeat provisioning reuses those recorded packages rather than selecting a new build.

Before a release is published, pass repeatable `--wheel PATH` options (Python API:
`wheels=[PATH, ...]`) to supply the matching application/SDK candidate wheels.
Planning reads wheel metadata and hashes without building or installing anything;
application versions must match the submitting runner. Wheel content hashes also
participate in installation identity and are checked again before installation.
A package cannot have both a wheel and editable override. Other packages still use
the exact published version of the runner. `uv pip check` always runs after installing
the scientific stack, application wheels and any editable sources.

MatFlow's normal release caller uses an optional shared release workflow hook to
run `test_damask_input_files` against the built candidate wheel before either GitHub
or PyPI publication. The runner installs the candidate first; the same wheel is
supplied to provisioning. SDK releases must be published before MatFlow updates its
SDK dependency. The downstream bump workflow refreshes the reviewed third-party
locks, and MatFlow's bump-PR CI provisions from candidate wheels. The shared hook
must land in github-support before its callers are merged. Recovery also validates tags containing a catalogue; historical tags without
provisioning skip that check. Existing recovery confirmation checks still apply.

## Application-owned implementation classes

Provisioning is coordinated through `EnvironmentProvisioner` objects. The SDK registers
`UVProvisioner`, `DockerProvisioner`, `ApptainerProvisioner`,
`SingularityProvisioner` and `ImportProvisioner` by default. Each selected object
owns validation/resource preparation, executable definitions, installation/reuse,
and verification. The common coordinator handles binding conflicts, locking,
registration and persisted provenance; it does not switch on backend names.

Applications register additional or replacement classes using
`BaseApp(env_implementation_classes={"solver-docker": SolverDocker})`. Registrations
are scoped to that application. For example:

```python
from hpcflow.sdk.environments.provisioners import DockerProvisioner

class SolverDocker(DockerProvisioner):
    implementation_version = "1"

    def get_run_arguments(self):
        return [*super().get_run_arguments(), "--ipc", "host"]
```

The catalogue selects it with `type: solver-docker` inside the existing `docker`
implementation settings. The outer key remains `docker`, so site preferences such
as `prefer: [docker]` continue selecting the method independently of app policy.
The `type` value is an explicit registration name, never an arbitrary Python import.
A registry entry named `docker` can instead replace that application's default.

Generic Docker supports an image entrypoint, arguments, runtime arguments,
environment variables, network, workdir/mount policy and executable core counts.
Applications can override `get_run_arguments`, `get_environment_variables`,
`get_network`, `get_command`, or `get_environment` for more specific interfaces.
MatFlow registers `DamaskDockerProvisioner` in `matflow/environments/provisioners.py`;
it supplies the DAMASK OpenMP/network defaults. The generic SDK class does not
impose those defaults on unrelated images. The same effective runtime arguments
are used for readiness checks, with execution adding the work-directory mount and
host UID/GID mapping where enabled.

For an entirely new method, subclass `EnvironmentProvisioner` and implement:

- `prepare(source, variables)`: validate/normalise configuration and optionally
  return dependency-lock bytes, without installing anything.
- `get_environment(prefix=None)`: describe executable labels/commands and setup.
- `install(plan, environment, *, reuse_definition, uv_executable=None)`: return an
  `InstallResult` containing status, verification and any application wheel records.

Override `installation_prefix` and `identity_definition` when needed for managed
installations or additional resource hashes. UV subclasses can specialise `get_uv`
and the environment factory while reusing locked-stack and candidate-wheel handling.
Custom method names must be included in the caller/site's preferences.

Class identity and `implementation_version` participate in installation fingerprints
and are saved in resolution records. Bump the class version when changing installation
or runtime policy. Ship implementation code with the application, including it in
frozen builds; catalogue files contain configuration, not executable Python paths.

## SDK package layout

The high-level planning/provisioning APIs live in `hpcflow.sdk.environments`.
Implementation classes and their registry live in its `provisioners` subpackage:

```text
hpcflow/sdk/environments/
  __init__.py
  catalogue.py
  applications.py
  editable.py
  checks.py
  provisioners/
    __init__.py
    base.py
    uv.py
    docker.py
    apptainer.py
    imported.py
    registry.py
```

Import `EnvironmentProvisioner`, `UVProvisioner`, `DockerProvisioner`,
`ApptainerProvisioner`, `SingularityProvisioner` and `ImportProvisioner` from `hpcflow.sdk.environments.provisioners`. Application code
continues to use the existing `app.provision_environments` and `app.setup_site`
entry points.

## Checks before submission

Checks run by default, controlled by the `check_envs` config item (default
`true`). Override per submission with `--check-envs/--no-check-envs` on
`matflow go`, `matflow workflow PATH submit` and `demo-workflow go`. HPCFlow uses
the same flags. The Python equivalent is `workflow.submit(check_envs=False)`; the
make-and-submit APIs also accept it. A workflow template's `config` block can
also set either item.

Checks use the saved environment definitions for outstanding jobs, rather than
selecting definitions from the catalogue again. All pending submissions are
checked before any jobs launch. A failed check stops submission, including when
`ignore_errors=True`. Submission without the flag keeps its existing behaviour.

UV checks exercise the saved Python executable and setup, declared imports,
application/SDK versions when required, and editable source locations. Docker
checks contact the daemon, inspect the pinned image's digest/platform and run its
declared readiness command. They never install packages or pull missing images.
Imported environments rerun any `check_commands` from the saved implementation
against the saved environment setup.
An application-specific provisioner can override `check(environment)` to return
a verification dictionary, or `None` when it has no check. Ordinary configured
environments with a `python_script` executable use the Python check too.

Environments with no supported check produce an explicit warning and `unchecked`
result; an empty environment needs no check. These checks run on the submission
host using the configured default shell. They do not verify batch-node access,
all resource-specific executable variants, or successful scientific execution.
`submission.check_environments()` runs the same checks without submitting and
returns the reports. Reports are returned/printed for this attempt; the stored
provisioning verification remains the result captured during provisioning.

Provisioner identities must match the current implementation. After changing
provisioner classes during development, reprovision the affected environments
and create a fresh workflow. Existing submissions retain their saved environment
snapshots, so reprovisioning alone does not update them.

## DREAM.3D legacy distributions

MatFlow registers `Dream3DProvisioner` (catalogue type `dream3d`, based on UV).
It combines a managed DREAM.3D distribution with the Python environment used by
existing preprocessing and parsing actions. Both `dream_3D_runner` and
`python_script` are registered in `dream_3D_env`.

The final legacy version is **6.5.171**. Its official download is now
[available on request](https://dream3d.bluequartz.net/Download/); the former
public Linux binary URL returns 404. DREAM3D-NX is a separate successor and is
not substituted for the legacy executable.

Import an extracted Windows distribution:

```powershell
matflow env provision dream_3D_env --var dream3d_source 'C:\software\DREAM3D-6.5.171-Win64'
```

A local folder is hashed during planning and reused in place, preserving its
existing setup. An archive is hashed and extracted into managed storage. Vendor HTTPS links require a supplied
`dream3d_sha256`. Archives with a top-level directory need `dream3d_subdir`.
ZIP and TAR are supported; TAR uses the standard-library data extraction filter.
Native binaries retain their bundled libraries and plugins. The Python component
currently reuses the locked DAMASK 3.1 scientific/parser dependencies.

The SDK's `environments.binaries` helper streams and verifies downloads, extracts
archives within staging directories and publishes a managed copy with a tree
checksum. Existing installations are verified before reuse. Submission checks verify managed archive extractions without needing the source
archive. Existing-directory checks verify that directory in place.
Local-source planning still requires the original to construct a new pinned plan.

Readiness uses an empty pipeline via `--pipeline`, not help/version flags:
this Windows build presents help as a modal dialog when launched by PowerShell.
Qt is configured for headless execution and the probe has a bounded timeout.
An empty pipeline checks startup, not scientific accuracy. Windows x86-64 and
Linux x86-64 are selected by the built-in definition; a Linux archive and system
libraries still need validation. Use shared storage for cluster installations.

The Windows definition records `windows_compatibility: WIN8RTM`, corresponding
to Windows 8 compatibility. The supplied installation already had that setting
in its per-executable Windows registry entry. Relocating it lost the setting and
caused native heap-corruption exits during microstructure generation. The
provisioned command now applies `__COMPAT_LAYER` only to the native child process,
through the provisioned Python interpreter, without changing the registry or
subsequent jobs. A custom catalogue can set the option to `null`. Linux ignores
this Windows-only option.

## Site modules with managed Python

A UV implementation may extend an application's built-in Python installation and
add site-native executable interfaces. The base stays in the application's
catalogue, so a site need not duplicate Python versions or dependency locks:

```yaml
uv:
  base_installation: damask-python-3.1.0
  setup:
    - module load /site/modules/dream3D/6.5.171
  executables:
    - label: dream_3D_runner
      instances:
        - command: PipelineRunner
          num_cores: 1
          parallel_mode: null
```

`base_installation` names a concrete UV installation in the application's
`builtin://catalogue.yaml`. Its lock is read from the same packaged resources,
then site settings are applied. Chained bases and another custom provisioner as
a base are rejected. The normalized base, setup, native commands and lock hash
participate in installation identity. Application/SDK version binding and editable
source options work as for other UV environments.

A managed `python_script` executable is always generated. It runs one Python
process even in a multicore job, so Python input and output scripts can share a
job with a parallel solver. Reapply setup with `--replace` to refresh existing
managed environment definitions. Additional executable labels must be unique
and cannot replace `python_script`. UV checks validate Python/imports
through the selected setup; they do not independently verify additional solver
or MPI commands. Existing native-only software can still use import recipes,
without installing an unnecessary Python environment.

The Manchester CSF3 site migration uses this for DREAM.3D and OpenFOAM, replacing
the legacy `venv_path` activation. DAMASK, MATLAB/MTEX, VPSC and CIPHER keep their
site-provided native-only import interfaces. Cluster execution remains to be
validated against the actual module installations.


## Setup entry points and migration policy

Use `matflow setup SITE` for a site profile and `matflow env provision` for
individual environments. Provisioning can create software or connect to an
existing installation. A recipe import only registers executable definitions;
it does not prove the solver, MPI launcher or existing SIF works.

MatFlow resolves CSD3 and CSF3 from a pinned revision of
[matflow-sites](https://github.com/hpcflow/matflow-sites). No checkout or export
is needed for the published profiles. Cambridge still requires
`--var sif_path /path/to/damask.sif`. To test a local profile change, use the site
repository's exporter and pass the resulting YAML through `setup --profile PATH`.
The separate configuration and environment import commands are unchanged.
Built-in locks and application policy remain in
`matflow/data/environments/` and `matflow/environments/provisioners.py`.

Legacy `env_configure_dream3d` and `env_configure_damask` now emit deprecation
warnings, with CLI migration guidance. They remain callable: old arguments and
return semantics must not silently change to performing managed installations.
MATLAB/MTEX and MOOSE retain their helpers until equivalent recipes/classes exist.
`env_configure_python_all` also remains pending a requirements/version audit;
registering one interpreter under many names is not dependency verification.
The SDK's `env setup python` remains an explicit way to register an active
interpreter for the simple first-run demonstration.

Canonical next-docs setup prose lives in the docs worktree at
`docs-next/shared/setup/provisioning.rst.inc` and
`docs-next/shared/setup/environment-terminology.rst.inc`; use the snapshot export
script rather than editing MatFlow `_shared` copies. The MatFlow
`install/environments.rst` page links to that decision path. The detailed current
handoff is `docs/environment-provisioning-handoff-2026-12-14.md`.
