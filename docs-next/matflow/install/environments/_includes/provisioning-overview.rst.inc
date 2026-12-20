.. note::

   Provisioning is in development. MatFlow now has UV locks and digest-pinned
   DAMASK Docker and HPC container definitions. The published CSD3 and CSF3 site
   profiles are still marked draft and need further cluster validation.

The model separates three sources of information: **what the workflow needs**,
**how the application can provide it**, and **what the site prefers**.

.. shared-include:: setup/environment-terminology.rst.inc

.. _provisioning-setup-path:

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
     - ``matflow setup SITE`` uses the pinned site profiles. Follow the site's
       README for required variables. To use a custom profile, export it and pass
       ``--profile PATH``.
   * - Local tools with built-in definitions
     - ``matflow env provision NAME`` with explicit version specifiers
       where needed. Use ``--dry-run`` to inspect the selection first.
   * - Existing DREAM.3D distribution
     - Use the same provisioning command with ``--var dream3d_source DIRECTORY``.
       Python is managed; the supplied distribution remains in place.
   * - Existing SIF file
     - ``--method apptainer-sif`` or ``singularity-sif`` copies it into managed
       storage; add ``--in-place`` to use it where it is
       (see :ref:`provisioning-damask-sif`).
   * - Existing cluster modules
     - Select a site implementation referring to that software. Registration
       does not install, checksum or runtime-verify an imported solver.
   * - Environment definitions in a YAML file
     - ``matflow env provision NAME --from-file PATH``
       (see :ref:`provisioning-from-file`).
   * - Development checkouts
     - Add repeated ``--editable PATH`` arguments to UV provisioning.
   * - Unusual installation or launch commands
     - Supply a custom catalogue. Write a provisioner class only when the
       available declarative settings cannot express the required behaviour.

.. _provisioning-managed-external:

Managed and external environments
---------------------------------

``env provision`` either installs a **managed** copy of the software, which
MatFlow pins, checks and can clean up, or registers **external** software that is
used where it already is. External software can change without MatFlow noticing,
and MatFlow never deletes it. ``env provision --show`` marks external methods, and
``env list`` has a *Managed* column.

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - Method
     - Kind
     - Notes
   * - ``uv``, ``micromamba``
     - Managed
     - Installed from hashed locks under the provisioning root.
   * - ``apptainer``, ``singularity``
     - Managed
     - Digest-pinned image converted to a checksummed SIF under the root.
   * - ``apptainer-sif``, ``singularity-sif``
     - Managed
     - Your SIF is checksummed and copied under the root; the original can then
       be removed.
   * - ``apptainer-sif``, ``singularity-sif`` with ``--in-place``
     - External
     - Your SIF is used where it is, without copying or checksumming. Readiness
       and version checks still run.
   * - ``docker``
     - Managed
     - Digest-pinned image. It is stored in Docker's image cache, which
       ``env clean`` does not remove.
   * - ``matlab`` ``existing``
     - External
     - Paths are checked; MATLAB is not run or copied.
   * - ``import`` (site modules), ``--from-file``
     - External
     - Registers existing definitions; only declared check commands run.
   * - ``--use-current``
     - External
     - Uses the active Python environment. ``env status`` still compares its
       recorded application versions.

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
The retired Python-all setup path is replaced by
``matflow env provision --all-python``. The generic ``env setup python`` command
also remains available for explicitly registering the active interpreter; it does
not install software or establish a locked dependency set.

Common commands
---------------

Use ``--show`` to discover available names, versions and methods, and
``--dry-run`` to inspect a plan before installation::

    matflow env provision --show
    matflow env provision damask --dry-run
    matflow env provision damask
    matflow env provision --all-python

For version selection, custom catalogues, site profiles and file locations, see
:doc:`catalogues-and-site-profiles`. For software-specific instructions, choose a
page from :doc:`index`.
