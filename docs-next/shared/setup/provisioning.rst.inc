.. note::

   Provisioning is in development. MatFlow now has UV locks and digest-pinned
   DAMASK Docker definitions. Site setup metadata and complete workflow validation
   are still needed before ``matflow setup cambridge-CSD3`` provides a full setup.

The model separates three sources of information: **what the workflow needs**,
**how the application can provide it**, and **what the site prefers**.

.. shared-include:: setup/environment-terminology.rst.inc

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
  and dependency locks, shipped under the application's ``data/env_impl`` directory. A workflow bundle can
  instead provide a catalogue with relative supporting files.
* **Site configuration** selects versions and preferred implementations and adds
  module setup. For MatFlow, this belongs in ``matflow-configs``. The provisioning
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

Testing application checkouts
-----------------------------

Repeat ``--editable PATH`` for each local Python project, including the application,
SDK and dependencies such as Formable. Names are read from ``pyproject.toml``
(``project.name`` or ``tool.poetry.name``), ``setup.cfg`` (``metadata.name``),
or a literal ``setup(name="...")`` in legacy ``setup.py`` files, without executing
a build. Conflicting checkouts for one distribution are rejected.
For example:

.. code-block:: console

   matflow env provision --name formable_env --editable /path/to/matflow --editable /path/to/hpcflow --editable /path/to/formable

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
