# Environment provisioning

The `feat/environment-provisioning` branch adds a shared HPCFlow SDK foundation for
explicit environment setup. MatFlow receives the commands through its existing SDK
integration. Template loading, workflow creation and diagram rendering do not install
software.

## Commands

```console
matflow setup cambridge-CSD3 --dry-run
matflow setup cambridge-CSD3 --var account PROJECT --var sif_path /shared/damask.sif
matflow env provision provisioning/site.yaml --remote --dry-run
matflow env provision --name damask_parse_env --specifier version 3.0.0a7 --dry-run
```

With no source argument, `env provision` uses `builtin://env_impl.yaml` from the
application package. Use `--specifier KEY VALUE` with exactly one `--name` to select
a version. The Python API also accepts several environment requirements at once.
Ambiguous versions fail; selection never guesses the newest scientific software.

`setup` resolves `SITE.yaml` through the existing `remote_import_dir`, including its
configuration override. It imports the site's configuration and provisions the selected
environments. `--profile FILE_OR_URL` permits a local site profile while developing
metadata. `--root PATH` selects a persistent installation directory accessible to compute
nodes. Registered executable paths are absolute, so choose this location before setup.

**MatFlow now has a development catalogue with UV locks and pinned DAMASK Docker
images.** Its Python locks target MatFlow 0.6.0a11, HPCFlow 0.5.0 and Python 3.12.12.
Site setup metadata and full workflow validation still need completing. Profiles
without a provisioning section import configuration only and report that explicitly.
Supported methods are UV, Docker and recipe import; Conda remains future work.

## Application-owned catalogues

By default an application ships these resources:

```text
matflow/data/env_impl/
  env_impl.yaml
  locks/damask-python-a7.txt
  locks/damask-python-a3.txt
  recipes/damask.yaml
```

`BaseApp(env_implementations_dir="data.env_impl")` configures the package-relative
directory. Assets are read with `importlib.resources`; no paths into temporary package
extraction directories are retained. Resource reads and provisioning from ZIP packages
are covered by tests. Applications building frozen executables must include this data
in their own PyInstaller hook (for example using
`collect_data_files("matflow.data.env_impl")`) and test the resulting executable.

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
catalogue: builtin://env_impl.yaml
environments:
  damask_parse_env:
    specifiers: {version: 3.0.0a7}
    prefer: [uv]
    # Optional commands run for installation, verification and workflow execution.
    # setup: ["module load ..."]
```

The existing site profile retains its `invocation` and `config` sections and adds:

```yaml
provisioning:
  source: provisioning/cambridge-CSD3.yaml
  prefer: [uv, import]
```

Alternatively `provisioning.source` can directly reference `builtin://env_impl.yaml`,
with `provisioning.requirements` mapping environment names to required specifiers.
A selection manifest can reference a relative local/remote catalogue instead of a
built-in one. Catalogue chaining is deliberately unsupported. Site setup preserves
previously registered environment sources across repeat imports.

Site version constraints and explicit caller requirements must agree. Site preferences
can select an implementation but cannot silently change a requested software version.
Shared setup commands affect installation identity; aliases with different site setup
therefore do not accidentally reuse the same installation.

Asset references are contained relative paths, resolved against the catalogue owning
the recipe, rather than against the site selection file. `..` traversal and absolute
asset references are rejected. `--var KEY VALUE` uses existing variable substitution;
unselected environment variants and imported recipes do not require their variables.

## UV provisioning and verification

The default UV binary is pinned under `ROOT/tools/uv/VERSION/PLATFORM`. Its official
release archive is SHA-256 checked before extracting only the executable. No shell
profile or PATH changes are made. `--uv-executable PATH` selects an existing matching
version instead. The version and checksums live in `sdk/env_impl/uv.py` and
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

`verify_application` defaults to `true`: verification imports the application and
HPCFlow and checks versions against the submitting installation. The lock must contain
those matching versions. For helper environments whose scripts do not import MatFlow,
set `verify_application: false`; verification checks the interpreter and `check_imports`
without requiring MatFlow/HPCFlow in that environment. Use this only when the scripts
actually support that separation.

Verification uses the candidate's real setup and executable before registering it.
It runs on the current machine, not a compute node, and does not verify external solvers.
The `import` backend reads an existing environment definition, supports arbitrary
executable labels, registers it and reports `verified: false`. It does not install
software or download containers.

## Docker images

Docker definitions require an immutable `repository@sha256:digest` image reference,
`platform` (`linux/amd64` or `linux/arm64`), an `executable` label and nonempty
`verify_args`. Optional `args` follow the image entrypoint. Provisioning requires
an installed client and running daemon; it does not install Docker. It reuses an
existing image or pulls the pinned digest, verifies its platform/digest and runs
the declared readiness check before registering the executable.

MatFlow's two legacy solver images use `DAMASK_grid` as their entrypoint and
`--help` as the readiness check. The default executable is serial/single-core,
mounts the action's working directory at `/work`, disables networking and sets
`OMP_NUM_THREADS=1`. POSIX execution maps the host UID/GID to preserve output-file
ownership. Readiness does not prove a complete simulation or availability on
compute nodes. Docker must already be available in the invoking terminal; site
setup may need a different implementation on clusters that do not support Docker.

## Reuse, records and failures

A stable installation fingerprint covers the resolved implementation, dependency-lock
contents, host platform and pinned UV version. Application execution environments also
include the submitting application/version. Role names and specifiers are separate
bindings, so identical installations can serve several roles. `ROOT/envs/uv-FINGERPRINT`
is independent of any one role name.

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
matflow env provision --name damask_parse_env --specifier version 3.1.0 --editable . --editable ../hpcflow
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
