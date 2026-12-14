.. note::

   Provisioning is in development. MatFlow now has UV locks and digest-pinned
   DAMASK Docker and HPC container definitions. Draft CSD3 and CSF3 profiles exist
   locally in ``matflow-sites``; they still require cluster validation and publication.
   Until published, export a profile and pass its path with ``setup --profile``.

The model separates three sources of information: **what the workflow needs**,
**how the application can provide it**, and **what the site prefers**.

.. shared-include:: setup/environment-terminology.rst.inc

Choose a setup path
-------------------

Provisioning creates software installations or connects an environment to existing
software. Use one of these paths:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Use case
     - Path
   * - Supported cluster
     - ``matflow setup SITE``; while profiles are unpublished, use an exported
       profile with ``--profile PATH``. Follow its README for required variables.
   * - Local tools with built-in definitions
     - ``matflow env provision NAME`` with explicit version specifiers
       where needed. Use ``--dry-run`` to inspect the selection first.
   * - Existing DREAM.3D distribution
     - Use the same provisioning command with ``--var dream3d_source DIRECTORY``.
       Python is managed; the supplied distribution remains in place.
   * - Existing cluster modules or SIF
     - Select a site implementation referring to that software. Registration
       does not install, checksum or runtime-verify an imported solver.
   * - Development checkouts
     - Add repeated ``--editable PATH`` arguments to UV provisioning.
   * - Unusual installation or launch commands
     - Supply a custom catalogue. Write a provisioner class only when the
       available declarative settings cannot express the required behaviour.

The ``env_configure_dream3d``, ``env_configure_matlab`` and
``env_configure_damask`` and ``env_configure_python_all`` Python entry points
have been retired. Their signatures
remain for migration guidance, but every call raises ``NotImplementedError``.
They do not construct definitions, validate old paths, load/build containers or
save configuration. The corresponding ``env setup dream3d``, ``matlab`` and
``damask`` and ``python-all`` commands fail with an actionable migration message,
including when
old arguments refer to missing files.

Use provisioning for those environments. DREAM.3D takes its distribution
directory rather than the PipelineRunner path; MATLAB supports full MATLAB/MTEX
or Runtime-only setup; DAMASK takes a selected version or a custom catalogue for
local artifacts and runtime settings. Mutable registry image names must be
replaced with a digest-pinned image or a local archive. Previous current-Python
and implicit container-pull behaviour is not retained by these retired methods.

Only the MOOSE configurator remains active pending its Proteus solver definition.
Python-all is replaced by the explicit Python-suite manifest below. The generic ``env setup python`` command also remains
available for explicitly registering the active interpreter; it does not install
software or establish a locked dependency set.

Discover and select environments
--------------------------------

Environment names are positional; the built-in catalogue is the default source::

    matflow env provision --show
    matflow env provision gmsh_env moose_processing_env --dry-run
    matflow env provision damask_env
    matflow env provision damask_env --specifier version 3.0.0-alpha7
    matflow env provision --info
    matflow env provision --info --root /shared/project/matflow-environments

``--show`` lists names, specifiers, default choices and methods. A star marks a
method declared for another platform. Listing reads catalogue metadata only: it
does not evaluate installation recipes, inspect source distributions, read locks
or probe native tools. ``--info`` describes the selected/default root, UV tool and
cache paths, managed Python, environment directories and resolution records. It
does not bootstrap UV. ``env list`` instead shows registered execution definitions.
Existing registrations can refer to other roots; inspect
an environment's saved definition/record when locating a previous installation.

Without arguments, the command shows help. ``--all`` explicitly selects every
environment in the chosen catalogue or selection manifest::

    matflow env provision --source environments.yaml --all --dry-run

``--all`` cannot be combined with names. All selections are planned before
installation; missing variables, ambiguous versions or invalid recipes stop the
operation without starting a partial install. Built-in ``--all`` includes tools
requiring installation paths and container engines. For Python-only setup, use
the explicit suite below. ``--source`` now owns file/URL/builtin manifest paths;
old positional source arguments must be moved to that option. Repeated ``--name``
remains an alias for adding names, though positional names are preferred.

A catalogue can mark one variant of a named environment as its explicit default:

.. code-block:: yaml

    environments:
      damask_env:
        - default: true
          specifiers: {version: "3.1.0"}
          installation: damask-stable
        - specifiers: {version: "3.0.0-alpha7"}
          installation: damask-legacy

The referenced installation definitions must exist in that catalogue. With no
specifier constraints, a unique variant is selected directly or the tagged
variant is used. Defaults are maintained explicitly; the resolver never computes
a latest version or chooses a different release to work around a platform error.
The built-in DAMASK solver and parser default to 3.1.0. Explicit CLI or manifest
specifiers remain authoritative: partial constraints that match several variants
still fail rather than falling back to a default. Multiple defaults and non-boolean
``default`` tags are errors. The tag controls selection and does not alter an
installation's fingerprint when that same variant is requested explicitly.

Where the files belong
----------------------

* Application defaults, reusable Python locks and application-specific policy:
  ``matflow/data/environments/`` and ``matflow/environments/provisioners.py``.
* Cluster modules, scheduler settings, MPI launch policy and preferred recipes:
  ``matflow-sites/sites/SITE/``. Its exporter produces a profile and supporting
  files accepted by ``setup --profile``; exporting does not change local config.
* Project-specific recipes: a project catalogue with relative supporting files.
  Keep machine-specific paths in supplied variables rather than shared locks.
* Local registrations and provisioning records: the user's MatFlow configuration.
  Software lives at the selected provisioning root or at an explicitly supplied
  existing location. Choose storage visible to the execution nodes.

How the parts fit together
--------------------------

.. static-svg:: environment-provisioning.svg

:download:`Open or download the SVG <../../_static/environment-provisioning.svg>`.

Who defines what?
-----------------

* **Workflow requirements** identify environment names, software versions and
  executable labels. Today these selections are passed explicitly through the
  CLI or SDK; collecting them automatically from workflows is future work.
* **Application catalogues** describe environment definitions, their implementations
  and dependency locks, shipped under the application's ``data/environments`` directory. A workflow bundle can
  instead provide a catalogue with relative supporting files.
* **Site configuration** selects versions and preferred implementations and adds
  module setup. For MatFlow, this belongs in ``matflow-sites``. The older ``matflow-configs`` repository
  remains available for older installations; do not assume the remote default has changed. The provisioning
  root selects a persistent installation location accessible to compute nodes.

Setup and provisioning
----------------------

``setup SITE`` imports the site's configuration, then applies its provisioning
plan. ``env provision`` can also provision a selection directly. The resolver
checks version constraints and platform eligibility before choosing an
implementation; it stops on ambiguity or conflicting requirements.

The UV backend applies a UV implementation using a pinned, checksum-verified,
private **UV** executable. It creates a Python virtual environment from a hashed
requirements lock. Several environment names can reference a shared installation
definition and reuse the same installation.

The Docker backend pulls a digest-pinned image, verifies its platform and runs
a declared entrypoint readiness check before registering its executable. MatFlow
uses this by default for its stable and legacy DAMASK solver definitions. Docker
must already be installed and running. An import implementation registers an existing
environment definition for site-managed software. It does not install or verify
the solver that definition invokes.

Python installations are checked through their real setup commands and executable
before their definitions are saved. Helper environments can check Python and
imports without requiring the application; environments that need the application
also check its version. These checks run on the current machine and do not
establish compute-node or external-solver availability.

Python tools and the explicit suite
-----------------------------------

The built-in catalogue provides ``sklearn_env``, ``gmsh_env`` and
``moose_processing_env`` alongside the existing parser, Formable and DefDAP roles.
For a whole Python setup, inspect and apply the packaged selections::

    matflow env provision --source builtin://python-suite.yaml --all --dry-run
    matflow env provision --source builtin://python-suite.yaml --all

This manifest explicitly selects ``python_env``, scikit-learn 1.10.0, Gmsh 4.15.2,
PyVista 0.49.3 for MOOSE post-processing, DAMASK parser 3.1.0, Formable 0.1.22 and
DefDAP 1.3.1. The parser's ``3.1.0`` selector matches the DAMASK software stack;
its actual ``damask-parse`` package version is recorded in the lock. The
``moose_processing_env`` selector is ``pyvista_version``, independently of the
native Proteus/MOOSE solver version. Each role provides ``python_script``.
``python_env`` and ``sklearn_env`` share the same installation and import checks.

Select a subset using positional names, or make a project selection
manifest for different versions. For example::

    matflow env provision gmsh_env moose_processing_env --source builtin://python-suite.yaml

The suite uses managed, locked installations rather than registering whichever
Python happens to be active. It does not install the Proteus solver, DAMASK solver
or DREAM.3D. Use the individual native/container recipes for those tools. UV
verifies scientific imports and matching application versions; workflow-specific
numerical validation is separate.

The Gmsh and PyVista locks have been provisioned on Windows x64. Gmsh generated a
small 2D mesh, and MatFlow parsed synthetic Exodus geometry using PyVista/VTK.
Linux x64/glibc 2.28 wheel-only resolution also passed; Linux native execution
remains untested. Wheels may still need system shared libraries on a cluster.
See the test-suite instructions for the opt-in provisioning/native checks.

Testing application checkouts
-----------------------------

Repeat ``--editable PATH`` for each local Python project, including the application,
SDK and dependencies such as Formable. Names are read from ``pyproject.toml``
(``project.name`` or ``tool.poetry.name``), ``setup.cfg`` (``metadata.name``),
or a literal ``setup(name="...")`` in legacy ``setup.py`` files, without executing
a build. Conflicting checkouts for one distribution are rejected.
For example:

.. code-block:: console

   matflow env provision formable_env --editable /path/to/matflow --editable /path/to/hpcflow --editable /path/to/formable

The locked packages are installed first, then the requested checkouts are installed
editable without resolving runtime dependencies again. Dependency compatibility,
normal environment verification and checks of the imported source locations must
all pass. Build-system dependencies may be downloaded during editable installation.

This is a **mutable development installation**, separate from an ordinary locked
installation. Replacing a registered definition requires ``--replace``. Repeat
provisioning refreshes editable metadata and checks it again; source edits do not
force a different installation directory. These options apply to UV implementations,
including those selected by ``setup SITE``; they do not modify Docker images.

Resolution records include source paths, Git revisions and dirty status where
available. They do not archive local edits or freeze the checkout: changing a
source file can change an already-created workflow's execution. This mode is useful
for local development and CI, while immutable application artifacts are needed
for archival reproduction.

Application-owned implementations
---------------------------------

Provisioning implementations are classes registered by the application. The SDK
provides UV, generic Docker and imported-definition implementations; applications
can extend those classes or register a new method. A catalogue ``type`` selects an
explicitly registered implementation while the outer method key, such as ``docker``,
remains available to site preferences.

MatFlow's DAMASK Docker class supplies the solver's OpenMP and network defaults.
Other Docker images can use different entrypoints, arguments, environment variables
and executable interfaces without changing SDK code. Class identity and policy
version are retained with provisioning records and installation fingerprints.

Application versions and releases
---------------------------------

Scientific dependency locks omit MatFlow and HPCFlow themselves. Provisioning
installs the exact submitting application and SDK versions separately, verifies
wheel checksums and records the artifacts used. Both versions contribute to
installation identity. This avoids having a release package contain its own wheel
hash or require itself to be published before its locks can be built.

For an unpublished release candidate, repeat ``--wheel PATH`` for application/SDK
wheels matching the versions installed in the runner. Candidate content hashes
also affect installation identity. Each package may use a wheel or an editable
override. Dependency checks and normal verification remain enabled.

MatFlow's release validation provisions from its newly built candidate wheel and
runs the existing DAMASK regression before GitHub/PyPI publication. SDK-bump PRs
refresh the reviewed third-party locks and test candidate wheels too. Dependency
resolution is a lock-maintenance step, never part of runtime provisioning.

What is retained?
-----------------

Successful provisioning saves environment definitions, including their executable
commands, and a **resolution record**:
selected recipe, dependency-lock contents and hashes, platform, installation
location, tool version and verification results. Each submission embeds its
selected environments and their provisioning records. Access a record through
``workflow.submissions[index].environments.get(name=...).provisioning``.
Its ``installation`` section retains the provisioning-time details; an additional
``submission`` section records the capture time and refreshed Git revision and
dirty status for editable sources. Prior submissions keep their own snapshots.

This refresh observes Git state; it does not re-verify the installation or archive
source files, patches or untracked content. Edits after submission can still affect
execution. Replaying a saved resolution is future work.

An unchanged managed installation is reused and checked again. A failed new UV
installation is removed before an environment definition is registered; Docker
images remain cached in the daemon. Imported definitions are not checked. Loading
a template or generating its workflow diagram does not provision software.

Check before submitting
-----------------------

Add ``--check-envs`` to check the saved environments before any jobs launch::

    {{ app_package_name }} go workflow.yaml --check-envs
    {{ app_package_name }} workflow /path/to/workflow submit --check-envs

Use ``workflow.submit(check_envs=True)`` from Python, or
``submission.check_environments()`` to return reports without submitting.
Python checks exercise the saved executable, setup, declared imports and required
application versions; UV checks also verify declared editable source locations.
Docker checks verify the pinned local image and run its readiness command.
No packages are installed and missing images are not pulled. A failed check stops
submission; environments with no supported check are explicitly reported as
unchecked. Checks run on the submission host using the default shell, so they do
not establish batch-node readiness or cover every parallel executable variant.

HPC containers with Apptainer or Singularity
--------------------------------------------

MatFlow's DAMASK catalogue offers ``apptainer`` and ``singularity`` implementations
alongside Docker, which remains the default. On a Linux cluster, select an engine
and put installations on storage visible to execution nodes::

    matflow env provision damask_env --specifier version 3.1.0 --method apptainer --root /shared/project/matflow-environments

Use ``--method singularity`` for a site providing that command. Both engines need
Bash and support for ``--no-eval``. Site selections can set ``prefer: [apptainer]``
and ``setup: ["module load apptainer"]`` for ``damask_env``. Use the site's actual
module name; module setup applies during provisioning, checks and execution.
The full CSD3 profile still needs validation on that cluster.

Provisioning converts the pinned OCI source to a managed SIF, verifies its readiness
command and records a SHA-256 for that local artifact. Subsequent provisioning
checks the checksum before reuse. Jobs execute the local SIF without downloading
images. The same absolute installation path must be available on compute nodes.
Configure engine caches and temporary build space in site setup when needed.

The generic provisioners support image runscripts or explicit commands, clean
environments, bind mounts and runtime options. MatFlow's initial DAMASK choices
use the image runscript with one OpenMP thread. MPI and multi-node launch policies
are not configured. ``--check-envs`` verifies the SIF checksum and runs readiness
on the submission host; it never pulls missing images or repairs installations.
If container execution is restricted to compute nodes, provision from an
interactive allocation; scheduled verification is not implemented yet. Native
execution still needs validation on a Linux cluster.

Local container artifacts
-------------------------

Custom catalogues can select a registry ``image``, a local Docker ``archive``,
or, for Apptainer/Singularity, an existing ``sif``. Choose exactly one source.
The engines must already be installed. ``engine`` can supply a command name or
absolute executable path; ``run_args`` supplies additional runtime options.

For example, save this as ``local-containers.yaml`` to manage an existing SIF::

    schema_version: 1
    environments:
      damask_env:
        specifiers: {version: "3.1.0"}
        prefer: [singularity]
        implementations:
          singularity:
            platform: linux/amd64
            sif: {source: "<<var:sif_path>>"}
            executable: damask_grid
            command: [DAMASK_grid]
            verify_args: ["--help"]
            environment: {OMP_NUM_THREADS: "1"}

Apply it with::

    matflow env provision damask_env --source local-containers.yaml --var sif_path /shared/images/damask.sif --root /shared/project/matflow-environments

The declared version is your selection metadata, not an independently measured
solver version. Set ``command`` when the image needs an explicit binary; omit it
for the image runscript. The readiness arguments must suit the particular image.
This generic example does not replace site MPI launch policy such as CSD3's
InfiniBand/PMIx configuration.

A SIF source is hashed while planning, copied to managed storage, checksum-checked
and run through its declared readiness check before registration. Jobs and later
checks use that copy; the original is no longer required. Choose storage with
space for the image and visibility from execution nodes.

To build a SIF from a local ``docker save`` archive, replace ``sif`` with::

    archive: {source: "<<var:archive_path>>"}

This requires an archive containing one image. The engine converts it using the
`documented docker-archive transport <https://apptainer.org/docs/user/latest/build_a_container.html>`_.
It does not pull from a registry. The archive checksum is checked before and
after conversion, and the resulting SIF receives its own checksum and readiness
check. Archive conversion and actual Linux execution still need native validation.

For Docker, use a ``docker`` implementation with ``platform``, ``executable`` and
``verify_args`` as usual, replacing its registry ``image`` with::

    archive:
      source: "<<var:archive_path>>"
      image: damask:local

``archive.image`` selects a tag or image ID inside the archive when necessary;
it is not a registry pull request. A multi-image archive must select one distinct
image. Planning reads Docker-save metadata and hashes the archive without
contacting Docker. Provisioning loads it only if the selected immutable image ID
is missing, then verifies the ID, platform and declared readiness command. Jobs
use that ID, so retagging another image cannot redirect them. OCI-layout archives
without Docker-save ``manifest.json`` are not supported.

Local source mappings accept an optional ``sha256`` to assert a known checksum;
otherwise planning records the file's hash. Relative local paths resolve beside a
local catalogue. Packaged/remote catalogues require absolute local paths. Planning
needs the source file even if a prior installation exists; submission checks use
saved records and need only the managed SIF or loaded Docker image. They never
load archives, rebuild SIFs, pull images or repair missing installations.

Container provisioner policies were versioned for these changes. Reprovision and
create a fresh submission when an older saved provisioner identity is rejected.
Managed provisioning retains digest pinning for registry sources; mutable registry tags
are not accepted by the retired DAMASK configurator or managed recipes.

Existing MATLAB and MTEX
------------------------

The built-in ``matlab_env`` offers an ``existing`` implementation. It connects to
software you have already installed; it does not install MATLAB, MTEX or Runtime
and does not activate a licence. For MATLAB with MTEX::

    matflow env provision matlab_env --var matlab_path "C:\Program Files\MATLAB\R2024b" --var mtex_path "C:\software\mtex"

Use the actual installation paths for your system; the example release name does
not select or verify a MATLAB version. For running precompiled tools with only
MATLAB Runtime::

    matflow env provision matlab_env --var matlab_runtime_path /opt/MATLAB/Runtime/R2024b

Both paths support ``--dry-run``. The full installation provides ``run_mtex``;
when ``bin/mcc`` (Bash) or ``bin/mcc.bat`` (PowerShell) exists it also provides
``compile_mtex`` and ``run_compiled_mtex``. ``run_precompiled_mtex`` is available
when Runtime is supplied, defaulting to the MATLAB directory for full installs.
Runtime-only setup does not advertise MATLAB or compilation commands.

Planning validates local directories and the selected MATLAB executable. Compiler
availability is captured in the recipe so its executable interface cannot silently
change between planning and registration. Paths are checked again before saving.
This is a filesystem check, not an execution check: setup reports ``verified: false``
and ``--check-envs`` reports the environment as unchecked. No MATLAB process,
licence checkout or compiled program is run. Native execution, compiler licensing,
MTEX compatibility and deployment-runtime compatibility still require validation
on the execution system. Existing installations are not copied, hashed or frozen.

For a module-managed cluster installation, continue using the site's recipe and
launch policy rather than inventing local installation paths. The retired
``env_configure_matlab`` helper raises ``NotImplementedError`` with the replacement
command; it no longer constructs definitions.

DREAM.3D legacy distribution
----------------------------

MatFlow's ``dream_3D_env`` can provision DREAM.3D 6.5.171 together with its Python
preprocessing/parsing environment. The final legacy release is now
`available on request from BlueQuartz <https://dream3d.bluequartz.net/Download/>`_.
The old public binary URLs are unavailable. DREAM3D-NX is a separate successor.

To import an existing extracted Windows distribution::

    matflow env provision dream_3D_env --var dream3d_source "C:\software\DREAM3D-6.5.171-Win64"

Local directories are hashed and reused in place, preserving their existing
setup. Archives are hashed and extracted into managed storage. For a vendor HTTPS link, provide ``dream3d_source`` and a
known archive checksum using ``--var dream3d_sha256 SHA256``. Set
``dream3d_subdir`` if the archive has a top-level folder. The built-in definition
selects Windows x86-64 or Linux x86-64 and provides both ``dream_3D_runner`` and
``python_script`` for existing MatFlow tasks.

Checks verify the distribution and Python environment, then execute an empty
pipeline. Help/version flags are avoided because this Windows build can display
a modal dialog. Qt is configured for headless execution. Reuse and submission checks do not download software. Managed archive
extractions do not need the source archive; existing directories remain in use.
Directory sources are not copied. Archive sources require enough space for the
managed extraction. Both the Python installation and native distribution must
remain accessible to execution nodes. Linux execution still needs
validation with a vendor Linux archive.

On Windows, the built-in definition applies Windows 8 compatibility
(``WIN8RTM``) only to the PipelineRunner child process. This matches the working
setting on the supplied Windows installation and avoids changing the registry or
compatibility of Python and other jobs. Custom catalogues can disable it with
``windows_compatibility: null``. The option is ignored on Linux.

Site-native tools alongside managed Python
------------------------------------------

Site catalogues can extend an application's concrete UV ``base_installation``
and add native ``executables``. Python versions and dependency locks stay in the
application. Module setup and native command interfaces stay in the site profile.
The generated ``python_script`` always points to managed Python; a manual virtual
environment activation is unnecessary.

The Manchester CSF3 migration uses this for DREAM.3D and OpenFOAM while retaining
the upstream modules and native commands. DAMASK, MATLAB/MTEX, VPSC and CIPHER
remain native-only imports. UV verifies Python and its imports through the setup;
it does not independently establish native solver or MPI readiness. The profile
still needs validation on the actual cluster.

CSD3 uses a distinct DAMASK 3.1.0 InfiniBand implementation, selected with
``site: cambridge-CSD3`` and ``build: ib``. It preserves the existing ``srun``/PMIx
launch command and ``UCX_TLS=^posix`` setting. Supply the site's existing SIF with
``--var sif_path /shared/path/damask-ib.sif``. This imported definition does not
pull or verify the SIF; its MPI suitability must be tested on CSD3.
