Configure and verify Python
===========================

.. shared-include:: setup/prerequisites.rst.inc

.. code-block:: console

   matflow env setup python

.. shared-include:: setup/check.rst.inc

.. code-block:: console

   matflow env check python

After the check passes, continue with :doc:`../user-guide/getting-started`.
Activate the same Python environment in each new terminal. Setup is needed once
per installation; verify again when you change the installation or its saved
execution environment.

.. shared-include:: setup/troubleshooting.rst.inc

Inspect or replace a saved definition
-------------------------------------

.. code-block:: console

   matflow manage get-config-path
   matflow env show --name python_env

To deliberately replace the saved definition, run the following from the Python
environment you intend to use, then verify it again:

.. code-block:: console

   matflow env setup python --replace
   matflow env check python

Other software and clusters
---------------------------

Use :doc:`environments` to describe external software. For cluster configuration,
continue with :doc:`../user-guide/configuration`. Keep machine-specific details
in configuration so templates can be reused on another system.
