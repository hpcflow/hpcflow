Python tools and the Python suite
-----------------------------------

The built-in catalogue provides ``sklearn``, ``gmsh``,
``moose_processing`` and ``mtex`` alongside the parser, Formable and
DefDAP roles. Provision the Python environments selected by the catalogue with::

    matflow env provision --all-python --dry-run
    matflow env provision --all-python

``--all-python`` discovers Python environments in the catalogue, uses compatible
locked installations where possible, and respects each installation's supported
Python versions. New Python environments do not need a separate suite manifest.
Use positional names to provision a subset, for example::

    matflow env provision mtex --dry-run
    matflow env provision gmsh moose_processing

The parser's ``3.1.0`` selector matches the DAMASK software stack; its actual
``damask-parse`` package version is recorded in the lock. The
``moose_processing`` selector is ``pyvista_version``, independently of the
native Proteus/MOOSE solver version. ``python`` and ``sklearn`` share the
same installation and import checks.

Python MTEX 1.0.0 is provided by ``mtex``, separately from the MATLAB
toolbox in ``matlab``. Its locked stack requires Python 3.13 because it needs
NumPy 2; it is not available on the catalogue's Python 3.12 installations.
``mtex`` provides the Python environment for the ``*_mtex_python`` task
schemas.

The managed suite uses locked installations rather than registering whichever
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

   matflow env provision formable --editable /path/to/matflow --editable /path/to/hpcflow --editable /path/to/formable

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
