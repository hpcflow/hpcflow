Your first local workflow
=========================

Run a materials example: generate a
linear elastic stress-strain curve and recover Young's modulus from its slope.
The calculation uses a 70 GPa modulus and runs entirely in Python, with no external
solver required.

Before you start
----------------

Complete the :ref:`quick setup <quick-setup>`, which provisions and checks the
Python environments, and keep MatFlow's Python virtual environment activated. Use a writable directory for the example
and its results. This walkthrough runs locally on one core, without a cluster
account or external solver.

.. shared-include:: first-run/copy-demo.rst.inc

.. code-block:: console

   matflow demo-workflow copy elasticity .

The copied files are:

.. code-block:: text

   elasticity/
   |-- elasticity.yaml
   |-- elastic_response.py
   `-- estimate_modulus.py

Run the workflow
----------------

From the same working directory:

.. code-block:: console

   matflow go elasticity --wait

The directory selects ``elasticity/elasticity.yaml``. Its relative script paths are
resolved beside that template. ``go`` creates and submits a workflow; ``--wait``
waits for execution to finish. Results go in a separate, timestamped workflow
directory, whose path is printed by the command.

Read the result
---------------

.. code-block:: console

   matflow show -1 --outputs

``-1`` selects the workflow of your most recent registered submission. The output
table identifies each task, element and iteration. For this example, its output
names and values include:

.. list-table::
   :header-rows: 1

   * - Output
     - Value
   * - ``demo_strain``
     - ``[0.0, 0.001, 0.002]``
   * - ``demo_stress_mpa``
     - ``[0.0, 70.0, 140.0]``
   * - ``demo_fitted_modulus_gpa``
     - ``70``

The fitted modulus recovers the original 70 GPa input. This teaching calculation
assumes a linear relation between stress and strain.
The table rounds scalar floats for display; the stored value keeps its full
precision. ``<unset>`` means an output has not been saved. Use
``matflow show -1 -f`` to inspect task status if an expected output is unset.

See stdout while running
------------------------

For a separate demonstration, submit another workflow and follow its output:

.. code-block:: console

   matflow go elasticity --follow

The fitting script prints the estimated modulus in GPa.
``--follow`` streams local jobscript stdout and stderr and also waits for execution
to finish. Printed messages help you follow execution; ``show --outputs`` reads
the saved parameters used by later tasks. Each ``go`` creates a new workflow.
If you rerun within the same timestamp interval and the name already exists,
supply a new workflow name with ``--name``.

.. shared-include:: first-run/troubleshooting.rst.inc

For command-not-found errors or Python verification failures, see the
troubleshooting section of :doc:`../install/configuration/python`.

Next, :doc:`adapt-demo` to change one input and compare the result.
Use :doc:`features/tasks` to understand how the template connects its calculations.
