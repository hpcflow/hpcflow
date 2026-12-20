Your first local workflow
=========================

Run a three-task workflow: generate
numbers, square them, and calculate their mean square. The CLI copies, runs and
inspects the example; the scripts contain only the calculations.

Before you start
----------------

Register :doc:`your current Python installation <../install/configuration/python>`
or :doc:`provision a managed environment <../install/environments/provisioning>`,
including the Python execution check. Keep the virtual environment where you
installed hpcflow activated. Use a writable directory for the example and its
results. This walkthrough runs locally on one core, without a cluster account
or external solver.

.. shared-include:: first-run/copy-demo.rst.inc

.. code-block:: console

   hpcflow demo-workflow copy numbers .

The copied files are:

.. code-block:: text

   numbers/
   |-- numbers.yaml
   |-- generate_numbers.py
   |-- square_numbers.py
   `-- summarise_numbers.py

Run the workflow
----------------

From the same working directory:

.. code-block:: console

   hpcflow go numbers --wait

The directory selects ``numbers/numbers.yaml``. Its relative script paths are
resolved beside that template. ``go`` creates and submits a workflow; ``--wait``
waits for execution to finish. Results go in a separate, timestamped workflow
directory, whose path is printed by the command.

Read the result
---------------

.. code-block:: console

   hpcflow show -1 --outputs

``-1`` selects the workflow of your most recent registered submission. The output
table identifies each task, element and iteration. For this example, its output
names and values include:

.. list-table::
   :header-rows: 1

   * - Output
     - Value
   * - ``demo_numbers``
     - ``[0, 1, 2]``
   * - ``demo_squared_numbers``
     - ``[0, 1, 4]``
   * - ``demo_mean_square``
     - ``1.66666666667``

The mean square is 5/3.
The table rounds scalar floats for display; the stored value keeps its full
precision. ``<unset>`` means an output has not been saved. Use
``hpcflow show -1 -f`` to inspect task status if an expected output is unset.

See stdout while running
------------------------

For a separate demonstration, submit another workflow and follow its output:

.. code-block:: console

   hpcflow go numbers --follow

The final script prints ``Mean square: 1.6666666666666667``.
``--follow`` streams local jobscript stdout and stderr and also waits for execution
to finish. Printed messages help you follow execution; ``show --outputs`` reads
the saved parameters used by later tasks. Each ``go`` creates a new workflow.
If you rerun within the same timestamp interval and the name already exists,
supply a new workflow name with ``--name``.

.. shared-include:: first-run/troubleshooting.rst.inc

For command-not-found errors or Python verification failures, see
:doc:`../install/configuration/python`.

Next, :doc:`adapt-demo` to change one input and compare the result.
Use :doc:`features/tasks` to understand how the template connects its calculations.
