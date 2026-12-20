Install
=======

MatFlow is installed as a Python package, then optionally *configured*, and its environments *provisioned*: MatFlow
creates the software environments its tasks run in and checks that they work.
For a local installation or an arbitrary HPC cluster, use the :ref:`general quick start <quick-setup>`.
On clusters with a `supported site profile <https://github.com/hpcflow/matflow-sites>`_, ``matflow setup SITE``
automatically configures MatFlow and provisions the site's execution environments; see the :ref:`known-sites quick start<quick-start-known-sites>`.

.. _quick-setup:

Quick start
-----------

1. **Install MatFlow** in a new Python virtual environment (Python 3.10–3.13):

   .. tab-set::

      .. tab-item:: Linux / macOS

         .. code-block:: console

            python -m venv .venv
            source .venv/bin/activate
            python -m pip install --pre matflow

      .. tab-item:: Windows PowerShell

         .. code-block:: powershell

            python -m venv .venv
            .venv\Scripts\Activate.ps1
            python -m pip install --pre matflow

   MatFlow currently publishes prerelease (alpha) versions, hence ``--pre``.
   Keep this virtual environment activated whenever you use MatFlow.

2. **Provision the Python environments** used by MatFlow's tasks:

   .. code-block:: console

      matflow env provision --all-python

   This provisions each Python environment in MatFlow's catalogue from locked
   requirements, using the same MatFlow version as the one you installed.
   Environments with compatible requirements reuse an installation; others get
   their own, with a supported Python version. MatFlow downloads its own pinned
   copy of `UV <https://docs.astral.sh/uv/>`_ and the required Python versions;
   you do not need to install them. Each environment is checked before it is
   saved. Add ``--dry-run`` to preview the plan first.

3. **Provision other environments (optional).** The Python environments are enough for the
   :doc:`../user-guide/getting-started` examples. Workflows using external
   software may need additional environments. Run only the commands you need,
   replacing the example paths with your own:

   * *DAMASK*: the default method uses Docker, which must be installed and running.

     .. code-block:: console

        matflow env provision damask

     For native installs, existing SIF files and cluster container options, see
     :doc:`environments/damask`.

   * *DREAM.3D* (uses an existing extracted distribution):

     .. code-block:: console

        matflow env provision dream_3D --var dream3d_source /path/to/DREAM3D

   Run ``matflow env provision --show`` to list available environments. For
   more examples and options, see :doc:`environments/provisioning`.

4. **View your installed environments:**

   .. code-block:: console

      matflow env list

   This lists the environments now available to tasks. MatFlow also checks the
   environments used by a workflow each time you submit it, and records the
   Python package versions used at run time. See :ref:`provisioning-check-before-submitting`.

You are now ready to run a workflow in :doc:`../user-guide/getting-started`!

.. note::

   On arbitrary HPC clusters, follow your site's policy for Python environments and run
   these commands on a login node with network access. Then configure the scheduler; see :doc:`configuration/local-and-cluster`.

.. _quick-start-known-sites:

Quick start on a known cluster
------------------------------

On your cluster's login node, install MatFlow in a new Python virtual
environment (Python 3.10–3.13):

.. code-block:: console

   python -m venv .venv
   source .venv/bin/activate
   python -m pip install --pre matflow

With the virtual environment active, run the command for your site. The site
profile configures Slurm, provisions the Python environments and connects to
site-provided solvers. You do not need to run any separate provisioning commands.

.. tab-set::

   .. tab-item:: Manchester CSF3

      .. code-block:: console

         matflow setup manchester-CSF3

      Check that you have access to the modules and software paths listed in the
      `CSF3 profile README <https://github.com/hpcflow/matflow-sites/tree/main/sites/manchester-CSF3>`_.

   .. tab-item:: Cambridge CSD3

      .. code-block:: console

         matflow setup cambridge-CSD3 --var sif_path /path/to/damask.sif

      Replace the example path with an existing DAMASK 3.1.0 InfiniBand SIF that
      your compute nodes can read. Setup does not download this image. See the
      `CSD3 profile README <https://github.com/hpcflow/matflow-sites/tree/main/sites/cambridge-CSD3>`_.

Add ``--dry-run`` to preview setup and ``--root PATH`` if the default installation
directory isn't visible to compute nodes. After setup, run ``matflow env list``
and check your Slurm account and partition before submitting. The profiles are
published but still marked draft: test a small representative workflow before
relying on a solver or MPI setup. See :ref:`provisioning-setup-path` for details.

More detail
-----------

.. list-table::
   :widths: 35 65

   * - :doc:`configuration/index`
     - Configure the active Python interpreter, shells, and cluster schedulers.
   * - :doc:`environments/index`
     - Provision execution environments or connect existing solvers and tools.
   * - :doc:`updating`
     - Upgrading MatFlow and its environments, and other ways to install.

.. toctree::
   :maxdepth: 2
   :hidden:

   configuration/index
   environments/index
   updating