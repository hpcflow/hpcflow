.. note::

   This draft targets the directory-template, bundled-demo and output-table
   improvements. Use an installation containing those changes; an older
   published package may not support all of the commands below.

Before you start
----------------

Complete :doc:`/install/index` and keep that Python environment activated in
your terminal. The getting-started examples run locally on one core using the ``direct``
scheduler; no cluster account or external solver is needed.

There are two environments to distinguish. The **Python virtual environment**
contains the installed application and its dependencies. A **workflow execution
environment**, such as ``python``, tells the application how to invoke that
Python installation when a task runs. Installing the package is the first step;
registering and checking its execution environment is the next.

Configure Python execution
--------------------------

Run the following from the activated Python environment. The setup command saves
a ``python`` definition using the current interpreter and registers its source
file in the application configuration. You do not need to write environment YAML
or edit ``environment_sources`` for this example.
