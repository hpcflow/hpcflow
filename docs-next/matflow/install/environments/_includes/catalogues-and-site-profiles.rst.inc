Use this guide when the built-in definitions do not fit your software or site.
For routine environment setup, start with the
:doc:`provisioning overview <provisioning>` or choose a
:doc:`software-specific guide <index>`.

.. _provisioning-discover:

Discover and select environments
--------------------------------

Environment names are positional; the built-in catalogue is the default source::

    matflow env provision --show
    matflow env provision gmsh moose_processing --dry-run
    matflow env provision damask --specifier version 3.0.0-alpha7
    matflow env provision --info
    matflow env provision --info --root /shared/project/matflow-environments

``--show`` lists names, specifiers, default choices and methods. A star marks a
method declared for another platform, and ``(external)`` marks a method that uses
existing software in place (see :ref:`provisioning-managed-external`). Listing
reads catalogue metadata only: it does not evaluate installation recipes, inspect
source distributions, read locks or probe native tools. ``--info`` describes the
selected/default root, UV tool and cache paths, managed Python, environment
directories and resolution records. It does not bootstrap UV. ``env list``
instead shows registered execution definitions.

Without names, ``--all`` explicitly selects every environment in the chosen
catalogue or selection manifest::

    matflow env provision --source environments.yaml --all --dry-run

All selections are planned before installation; missing variables, ambiguous
versions or invalid recipes stop the operation without starting a partial
install. Built-in ``--all`` includes tools requiring installation paths and
container engines. For Python-only setup, use ``--all-python``. ``--source``
specifies a file, URL or built-in manifest. Repeated ``--name`` is an alias for
adding environment names; positional names are preferred.

A catalogue can mark one variant of a named environment as its explicit default:

.. code-block:: yaml

    environments:
      damask:
        - default: true
          specifiers: {version: "3.1.0"}
          installation: damask-stable
        - specifiers: {version: "3.0.0-alpha7"}
          installation: damask-legacy

The referenced installation definitions must exist in that catalogue. With no
specifier constraints, a unique variant is selected directly or the tagged
variant is used. Defaults are maintained explicitly; the resolver never computes
a latest version or chooses a different release to work around a platform error.
Explicit CLI or manifest specifiers remain authoritative: partial constraints
that match several variants still fail rather than falling back to a default.
Multiple defaults and non-boolean ``default`` tags are errors. The tag controls
selection and does not alter an installation's fingerprint when that same
variant is requested explicitly.

A variant can also take specifier values from the request with
``accept_specifiers``. For example, a variant with ``accept_specifiers: [version]``
and no ``version`` specifier matches any ``--specifier version VALUE``; the value
is saved with the environment and passed to readiness validators. Without that
option, the environment has no ``version`` specifier. When several variants
match, those offering the ``--method`` value are preferred, then variants that
define every requested specifier, then the default.

Catalogue and site files
------------------------

* Application defaults, reusable Python locks and application-specific policy
  belong in ``matflow/data/environments/`` and
  ``matflow/environments/provisioners.py``.
* Cluster modules, scheduler settings, MPI launch policy and preferred recipes
  belong in ``matflow-sites/sites/SITE/``. Its exporter produces a profile and
  supporting files accepted by ``setup --profile``; exporting does not change
  local config.
* Project-specific recipes belong in a project catalogue with relative
  supporting files. Keep machine-specific paths in supplied variables rather
  than shared locks.
* Local registrations and provisioning records live in the user's MatFlow
  configuration. Software lives at the selected provisioning root or at an
  explicitly supplied existing location. Choose storage visible to execution
  nodes.

How the parts fit together
--------------------------

.. static-svg:: environment-provisioning.svg

:download:`Open or download the SVG <../../../_static/environment-provisioning.svg>`.

Who defines what?
-----------------

* **Workflow requirements** identify environment names, software versions and
  executable labels. Today these selections are passed explicitly through the
  CLI or SDK; collecting them automatically from workflows is future work.
* **Application catalogues** describe environment definitions, their
  implementations and dependency locks, shipped under the application's
  ``data/environments`` directory. A workflow bundle can instead provide a
  catalogue with relative supporting files.
* **Site configuration** selects versions and preferred implementations and
  adds module setup. For MatFlow, this belongs in ``matflow-sites``. The older
  ``matflow-configs`` repository remains available for older installations; do
  not assume the remote default has changed. The provisioning root selects a
  persistent installation location accessible to compute nodes.

Implementation and verification
-------------------------------

``setup SITE`` imports the site's configuration, then applies its provisioning
plan. ``env provision`` can also provision a selection directly. The resolver
checks version constraints and platform eligibility before choosing an
implementation; it stops on ambiguity or conflicting requirements.

The UV backend uses a pinned, checksum-verified private UV executable. It creates
a Python virtual environment from a hashed requirements lock. Several
environment names can reference a shared installation definition and reuse the
same installation.

The Docker backend verifies a digest-pinned image and runs a readiness check
before registering its executable. See :doc:`damask` for MatFlow solver options.
An import implementation registers an existing environment definition for
site-managed software. It does not install or verify the solver that definition
invokes.

Python installations are checked through their real setup commands and
executable before their definitions are saved. Helper environments can check
Python and imports without requiring the application; environments that need
the application also check its version. These checks run on the current machine
and do not establish compute-node or external-solver availability.

Site-native tools alongside managed Python
-------------------------------------------

Site catalogues can extend an application's concrete UV ``base_installation``
and add native ``executables``. Python versions and dependency locks stay in
the application. Module setup and native command interfaces stay in the site
profile. The generated ``python_script`` always points to managed Python; a
manual virtual-environment activation is unnecessary.

The Manchester CSF3 migration uses this for DREAM.3D and OpenFOAM while
retaining the upstream modules and native commands. DAMASK, MATLAB/MTEX, VPSC
and CIPHER remain native-only imports. UV verifies Python and its imports
through the setup; it does not independently establish native solver or MPI
readiness. The profile still needs validation on the actual cluster.

CSD3 uses a distinct DAMASK 3.1.0 InfiniBand implementation, selected with
``site: cambridge-CSD3`` and ``build: ib``. It preserves the existing
``srun``/PMIx launch command and ``UCX_TLS=^posix`` setting. Supply the site's
existing SIF with ``--var sif_path /shared/path/damask-ib.sif``. This imported
definition does not pull or verify the SIF; its MPI suitability must be tested
on CSD3.
