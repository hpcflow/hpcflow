.. _environment-provisioning-terminology:

Terminology
-----------

These terms describe different parts of software setup. Here, an **environment**
is an |app| concept; use **Python virtual environment** when referring specifically
to a Python installation created by UV or another environment manager.

.. list-table::
   :header-rows: 1
   :widths: 17 49 34

   * - Term
     - Meaning
     - Example
   * - **Environment**
     - A named execution interface used by tasks. A task requests an environment
       name and, optionally, specifiers. Its registered definition supplies setup
       commands, executable labels and supported core counts.
     - ``damask_parse_env`` with ``version: "3.1.0"``, providing ``python_script``.
   * - **Implementation**
     - A recipe describing one way to provide an environment: the provisioning
       method, dependency lock or image, platform constraints and verification
       settings. It can describe creating software or connecting to an existing
       installation; the recipe is separate from that concrete installation.
     - A UV recipe using Python ``3.12.12`` and ``uv/damask-3.1.0.txt``;
       or a Docker recipe using a pinned image digest.
   * - **Installation**
     - The concrete software made available on a machine or container runtime.
       It can be created by provisioning or already exist. Several environment
       names can point to the same installation.
     - A virtual environment at ``ROOT/envs/uv-<fingerprint>``;
       or a particular image in a Docker daemon's image store.
   * - **Catalogue**
     - A collection of environment definitions, versioned implementations and
       referenced assets such as dependency locks. It describes available
       choices, rather than listing what is installed locally.
     - ``matflow/data/environments/catalogue.yaml`` and its supporting files.

The relationship is: **a catalogue describes the choices; a task requests an
environment; the resolver selects an implementation; provisioning creates or
reuses an installation; a registered environment definition exposes its
executables to tasks.**

One environment can have several implementations, such as a UV recipe and a
site-managed definition. Conversely, two different environment names can share
one installation when the same software provides both interfaces. A Docker
container is a temporary process used to execute an action; it is not the
catalogue, environment definition or cached image installation.

A software version such as ``3.1.0`` does not identify an implementation or an
installation by itself. The resolution record captures the selected recipe,
artifacts and installation details.

Related terms used in setup:

* A **provisioner** is the registered Python class that applies an implementation,
  such as ``UVProvisioner`` or ``Dream3DProvisioner``. Prefer this term to backend.
  A particular implementation supplies its dependency locks, image and settings.
* A **site profile** combines scheduler and shell configuration with environment
  selections and site-specific launch policy.
* An **installation definition** is a reusable blueprint in the catalogue's
  ``installations:`` section. That YAML key contains definitions, not existing
  installations. An environment's ``installation:`` reference selects a shared
  blueprint; it is not a filesystem path. The saved execution definitions in
  ``environment_sources`` are separate from this provisioning catalogue.

For example, MatFlow's catalogue has a ``damask_parse_env`` definition for
``3.1.0`` which references the installation definition ``damask-python-3.1.0``.
That blueprint offers a UV implementation. Applying it creates or reuses the
actual Python virtual environment, then registers a ``python_script`` command
that uses its interpreter.
