Choose execution environments
=============================

For a first local Python workflow, follow :doc:`configure` to
register and verify the active Python installation before running an example.

An |app| **environment** is a named execution interface. Its registered definition
provides setup commands, executable labels and supported core counts. The
**installation** is the software it invokes, such as a Python virtual environment
or a cached Docker image. Installing |app| does not install every solver used by
a workflow.

A provisioning **implementation** is a recipe for providing an environment, and a
**catalogue** groups the available definitions and recipes. See
:ref:`environment-provisioning-terminology` for the full terminology and examples.

Start by examining the environments required by the task schemas in your chosen
workflow. Use an available built-in definition when it matches your machine.
Otherwise, define the environment in a YAML file and register it through
``environment_sources`` in your configuration.

Here is a minimal environment for scripts run by the same Python installation:

.. code-block:: yaml

   - name: python_env
     executables:
       - label: python_script
         instances:
           - command: python "<<script_path>>" <<args>>
             num_cores: 1
             parallel_mode: null

If a task script imports |app|, its Python virtual environment needs the same
|app| version as the one used to submit the workflow.

.. note::

   See :doc:`provisioning` for the environment-provisioning model in development,
   including its application catalogues, site preferences and resolution records.

See :doc:`../user-guide/features/environments` for environment specifiers.
