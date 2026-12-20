Provision a managed Python environment
======================================

hpcflow can install a separate Python environment for running workflow tasks.
It uses Python 3.13 and a lock file for the runtime dependencies, then installs
the same hpcflow version as your submitting installation. Your active Python
environment is left unchanged.

Preview the plan, provision the environment, and verify the saved definition::

    hpcflow env provision python --dry-run
    hpcflow env provision python
    hpcflow env check python

Provisioning downloads the required tools and packages and registers
``python`` for use in workflow templates.
If you already registered a different ``python`` and want to switch to the
managed one, add ``--replace``. On a cluster, choose a provisioning location
that compute nodes can access (``--root PATH``).

If you prefer to reuse the Python installation where you installed hpcflow, see
:doc:`../configuration/python`. For other software, see :doc:`existing-software`.
hpcflow does not ship built-in solver recipes, but applications built on its SDK
can supply their own provisioning catalogues and implementations.
