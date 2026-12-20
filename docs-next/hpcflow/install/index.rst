Install & setup
===============

hpcflow is installed as a Python package. Then you tell hpcflow which Python to
use when running workflow tasks, and check that it works. Each step links to
more detail.

.. _quick-setup:

Quick setup
-----------

**1. Install hpcflow** in a new Python virtual environment (Python 3.10–3.13):

.. tab-set::

   .. tab-item:: Linux / macOS

      .. code-block:: console

         python -m venv .venv
         source .venv/bin/activate
         python -m pip install --pre hpcflow

   .. tab-item:: Windows PowerShell

      .. code-block:: powershell

         python -m venv .venv
         .venv\Scripts\Activate.ps1
         python -m pip install --pre hpcflow

hpcflow currently publishes prerelease (alpha) versions, hence ``--pre``. Keep
this virtual environment activated whenever you use hpcflow.

**2. Register this Python installation** to run workflow tasks:

.. code-block:: console

   hpcflow env setup python

This saves a ``python`` environment definition that uses the active
interpreter. Running it again is safe. Alternatively, use
:doc:`environments/provisioning` to install a separate Python environment with
locked dependencies.

**3. Check your setup:**

.. code-block:: console

   hpcflow env check python

This runs Python through the saved environment, in the same way as a workflow
task, and checks that it can import a matching hpcflow version. hpcflow also
checks environments each time you submit a workflow, and records the Python
package versions used at run time. See :doc:`environments/verification`.

You are ready to :doc:`../user-guide/getting-started`.

.. note::

   **On a cluster**, follow your site's policy for Python environments and run
   these commands on a login node with network access. Then configure the
   scheduler; see :doc:`configuration/local-and-cluster`.

More detail
-----------

.. list-table::
   :widths: 35 65

   * - :doc:`configuration/index`
     - Configure the active Python interpreter, shells, and cluster schedulers.
   * - :doc:`environments/index`
     - Provision a managed Python environment or register existing software.
   * - :doc:`updating`
     - Upgrading hpcflow, and other ways to install.

.. toctree::
   :maxdepth: 2
   :hidden:

   configuration/index
   environments/index
   updating