How the pieces fit together
---------------------------

The definitions live under ``template_components.task_schemas``.
Each ``objective`` gives a schema its name; ``tasks[].schema`` selects it.
An action's ``script`` names a Python file whose function has the same name as
the file. The ``python_script`` executable comes from ``python_env``.

Here, ``script_data_in: direct`` passes parameter values to the function, and
``script_data_out: direct`` stores the returned output values.
These settings describe data exchange, not the execution scheduler.

A task schema's declared outputs make values available to later tasks.
When an input has no explicit value, the engine can select a compatible upstream
source. :doc:`parameters` explains how to inspect and disambiguate that selection.

Common mistakes
---------------

* A script's returned dictionary key must match a declared output parameter.
* A script file must define the function the action expects to call.
* The selected execution environment must contain the application and the
  Python dependencies required by the scripts.
* Files left in an execution directory are not automatically permanent artifacts.
  Use :doc:`command-files` when you need to keep files.

Continue with :doc:`parameters` to follow values through these tasks, then
:doc:`sequences` to run the same computation for multiple input combinations.
