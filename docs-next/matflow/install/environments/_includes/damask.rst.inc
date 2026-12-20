Install a managed DAMASK solver, use an existing SIF image, or register a
native build. Use ``--specifier version VERSION`` to select a catalogue version.

Docker or Micromamba
--------------------

Docker is the default and must already be installed and running. MatFlow pulls
a digest-pinned image and checks that it runs before registering the solver::

    matflow env provision damask --method docker

To install a native solver from a conda-forge lock on Linux x86-64 or macOS
Apple Silicon, use Micromamba. This method is available for DAMASK 3.1.0 and
3.0.0-alpha7::

    matflow env provision damask --method micromamba --specifier version 3.1.0

.. _provisioning-hpc-containers:

HPC containers with Apptainer or Singularity
--------------------------------------------

MatFlow's DAMASK catalogue offers ``apptainer`` and ``singularity`` implementations
alongside Docker, which remains the default. On a Linux cluster, select an engine
and put installations on storage visible to execution nodes::

    matflow env provision damask --specifier version 3.1.0 --method apptainer --root /shared/project/matflow-environments

Use ``--method singularity`` for a site providing that command. Both engines need
Bash and support for ``--no-eval``. Site selections can set ``prefer: [apptainer]``
and ``setup: ["module load apptainer"]`` for ``damask``. Use the site's actual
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

.. _provisioning-damask-sif:

Local container artifacts
-------------------------

To provision DAMASK from a SIF you already have, select the built-in catalogue's
``apptainer-sif`` method::

    matflow env provision damask --method apptainer-sif --var sif_path damask.sif --specifier version 3.1.0 --root /shared/project/matflow-environments

The ``--specifier version`` value is optional and may be any DAMASK version. When
given, it is saved with the environment and provisioning fails unless
``DAMASK_grid --help`` reports the same version. Without it, the environment has
no version specifier and the reported version is only recorded. A relative
``sif_path`` is resolved against the current directory. Use
``--method singularity-sif`` for a site providing ``singularity`` instead. Pass
additional engine options with, for example, ``--var run_args "--bind /scratch"``.
The image runscript is run with one OpenMP thread.

By default the SIF is checksummed and copied under ``--root``, so the
environment is managed and the original can be removed. To use a large or shared
SIF where it is instead, add ``--in-place``::

    matflow env provision damask --method apptainer-sif --var sif_path /shared/images/damask.sif --in-place

The environment is then external: the file is not copied or checksummed, so
replacing it changes what jobs run without MatFlow noticing. Readiness and version
checks still run during provisioning and ``--check-envs``, and the file must stay
at the same path, visible to execution nodes. ``--in-place`` is only accepted
by SIF sources of the Apptainer and Singularity methods.

The ``apptainer-sif`` and ``singularity-sif`` methods only accept an existing
``sif`` source. They let one catalogue entry offer registry images through
``apptainer``/``singularity`` and a user-supplied SIF for the same environment.
Without one of these methods, the built-in DAMASK variants pull their pinned
registry images.

Custom catalogues can select a registry ``image``, a local Docker ``archive``,
or, for Apptainer/Singularity, an existing ``sif``. Choose exactly one source.
The engines must already be installed. ``engine`` can supply a command name or
absolute executable path; ``run_args`` supplies additional runtime options as a
list or a single string.

For example, save this as ``local-containers.yaml`` to manage an existing SIF::

    schema_version: 1
    environments:
      damask:
        accept_specifiers: [version]
        prefer: [singularity]
        implementations:
          singularity:
            platform: linux/amd64
            sif: {source: "<<var:sif_path>>"}
            executable: damask_grid
            command: [DAMASK_grid]
            verify_args: ["--help"]
            verify_validator: damask-version
            environment: {OMP_NUM_THREADS: "1"}

Apply it with::

    matflow env provision damask --source local-containers.yaml --var sif_path /shared/images/damask.sif --specifier version 3.1.0 --root /shared/project/matflow-environments

``verify_validator: damask-version`` compares any requested version with the
version the solver reports. Set ``command`` when the image needs an explicit
binary; omit it for the image runscript. The readiness arguments must suit the
particular image. This generic example does not replace site MPI launch policy
such as CSD3's InfiniBand/PMIx configuration.

A SIF source is hashed while planning, copied to managed storage, checksum-checked
and run through its declared readiness check before registration, unless
``--in-place`` is given. Jobs and later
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

.. _provisioning-from-file-damask:

Register a native build
-----------------------

If you've already built DAMASK from source, register your ``DAMASK_grid``
executable with MatFlow. Save this definition as ``damask-env.yaml``, using the
version you built and the absolute path to the executable. Replace the example
module name with the MPI module your build uses.

.. code-block:: yaml

    - name: damask
      specifiers:
        version: "3.1.0"
      setup: |
        module load openmpi/4.1.6
      executables:
        - label: damask_grid
          instances:
            - parallel_mode:
              command: /path/to/damask/bin/DAMASK_grid
              num_cores: 1
            - parallel_mode: distributed
              command: mpirun -np "$MATFLOW_RUN_NUM_MPI_RANKS" /path/to/damask/bin/DAMASK_grid
              num_cores:
                start: 2
                stop: null

MatFlow selects the executable command by the requested core count: it runs
``DAMASK_grid`` directly for one core and uses ``mpirun`` for two or more.
The MPI rank count defaults to the requested core count unless you set
``num_MPI_ranks`` in the workflow resources. Use your site's MPI launcher if
it requires something other than ``mpirun``.

Import the definition, then inspect the saved copy::

    matflow env provision damask --from-file damask-env.yaml
    matflow env show --name damask --specifier version 3.1.0

The output shows the saved setup and both executable instances (excerpt):

.. code-block:: text

    name          'damask'
    specifiers    {'version': '3.1.0'}
    setup         module load openmpi/4.1.6
    executables:

    damask_grid
      parallel_mode  None
      num_cores      {'start': 1, 'stop': 1, 'step': 1}
      command        /path/to/damask/bin/DAMASK_grid

      parallel_mode  'distributed'
      num_cores      {'start': 2, 'stop': None, 'step': 1}
      command        mpirun -np "$MATFLOW_RUN_NUM_MPI_RANKS" /path/to/damask/bin/DAMASK_grid

To check that the executable starts with the registered setup applied, first
open an environment shell::

    matflow env shell --name damask --specifier version 3.1.0

Then run the single-core command with ``--help`` inside that shell, using your
actual executable path::

    /path/to/damask/bin/DAMASK_grid --help

This checks the executable on the current machine, not the MPI launch.

The ``DAMASK_grid`` executable must remain at the configured path and be
available on the machines that run your workflows.

See :doc:`importing` for how MatFlow saves imported definitions.
