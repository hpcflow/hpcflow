Parameters and propagation
==========================

.. shared-include:: features/parameters-introduction.rst.inc

Follow the generated numbers
----------------------------

In :doc:`tasks`, the first task receives ``demo_start = 0``,
``demo_step = 1``, and ``demo_count = 3``.
It produces ``demo_numbers = [0, 1, 2]``.

The second schema consumes ``demo_numbers`` and produces
``demo_squared_numbers = [0, 1, 4]``. The third consumes those squared values
and returns ``demo_mean_square``. Their tasks do not need to copy the generated
lists into their own input mappings.

To choose the source explicitly, the second task could be written as:

.. code-block:: yaml

   - schema: square_numbers
     input_sources:
       demo_numbers: task.generate_numbers

This is useful when several preceding tasks could supply ``demo_numbers``.
The reference selects a task by its name; it does not name a Python script.

Inspect stored values
---------------------

After running :doc:`tasks`, read the saved outputs through the CLI:

.. code-block:: console

   hpcflow show -1 --outputs

Rows identify the producing task, element, iteration and output name. Follow the
intermediate list-valued outputs to the last task's scalar ``demo_mean_square``.
Use ``hpcflow show -1 -f`` for execution status. An ``<unset>`` output has not
been saved; a stored ``None`` is displayed separately as ``None``.

``-1`` selects your most recent registered submission. To revisit an earlier
workflow, use its local ID or its printed directory path:

.. code-block:: console

   hpcflow show ./WORKFLOW_DIRECTORY --outputs

Replace ``WORKFLOW_DIRECTORY`` with that workflow's directory name. The output
view reads saved data without querying the scheduler. Floats are rounded for
display, and large values are summarised. Increase ``--output-limit`` if the
table reports that rows have been limited.

.. dropdown:: Optional: read a full value through the Python API

   .. code-block:: python

      import hpcflow.app as app

      workflow = app.Workflow("WORKFLOW_DIRECTORY")
      final_case = workflow.tasks[-1].elements[0]
      print(final_case.get("outputs.demo_mean_square"))

These values come from the workflow's parameter store, so they remain accessible
after temporary execution directories have been cleaned up.

.. shared-include:: features/parameters-details.rst.inc
