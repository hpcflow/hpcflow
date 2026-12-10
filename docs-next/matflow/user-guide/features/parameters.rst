Parameters and propagation
==========================

.. shared-include:: features/parameters-introduction.rst.inc

Follow strain and stress through the workflow
---------------------------------------------

In :doc:`tasks`, ``elastic_response`` consumes a modulus in GPa, a maximum
strain and a point count. It returns two parameters: ``demo_strain`` and
``demo_stress_mpa``. Each is a list representing a complete curve.

The ``estimate_modulus`` schema declares these same two parameters as inputs.
Its task supplies neither value explicitly, so both come from the preceding
task. The fitted modulus is a new scalar output.

.. list-table::
   :header-rows: 1

   * - Parameter
     - Value in the first case
     - Meaning
   * - ``demo_youngs_modulus_gpa``
     - 70
     - Prescribed modulus in GPa
   * - ``demo_strain``
     - [0, 0.001, 0.002]
     - Dimensionless strain samples
   * - ``demo_stress_mpa``
     - [0, 70, 140]
     - Stress at the same samples in MPa
   * - ``demo_fitted_modulus_gpa``
     - 70
     - Estimated modulus in GPa

To choose the source explicitly, the second task could be written as:

.. code-block:: yaml

   - schema: estimate_modulus
     input_sources:
       demo_strain: task.elastic_response
       demo_stress_mpa: task.elastic_response

The two scripts check their required input shapes and physical assumptions.
The parameter names alone do not enforce those checks.

Inspect stored values
---------------------

After running :doc:`tasks`, read the saved outputs through the CLI:

.. code-block:: console

   matflow show -1 --outputs

Rows identify the producing task, element, iteration and output name. Follow the
intermediate list-valued outputs to the last task's scalar ``demo_fitted_modulus_gpa``.
Use ``matflow show -1 -f`` for execution status. An ``<unset>`` output has not
been saved; a stored ``None`` is displayed separately as ``None``.

``-1`` selects your most recent registered submission. To revisit an earlier
workflow, use its local ID or its printed directory path:

.. code-block:: console

   matflow show ./WORKFLOW_DIRECTORY --outputs

Replace ``WORKFLOW_DIRECTORY`` with that workflow's directory name. The output
view reads saved data without querying the scheduler. Floats are rounded for
display, and large values are summarised. Increase ``--output-limit`` if the
table reports that rows have been limited.

.. dropdown:: Optional: read a full value through the Python API

   .. code-block:: python

      import matflow as app

      workflow = app.Workflow("WORKFLOW_DIRECTORY")
      final_case = workflow.tasks[-1].elements[0]
      print(final_case.get("outputs.demo_fitted_modulus_gpa"))

These values come from the workflow's parameter store, so they remain accessible
after temporary execution directories have been cleaned up.

.. shared-include:: features/parameters-details.rst.inc
