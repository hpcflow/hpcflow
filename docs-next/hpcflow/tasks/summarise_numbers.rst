Calculate a mean square
=======================

**Schema:** ``summarise_numbers``

Calculate the arithmetic mean of an already-squared list.

Availability and execution
--------------------------

This schema is defined in the copied teaching demo's ``template_components``;
it is not a globally registered built-in schema. Keep that definition and the
supporting scripts when reusing the examples. It uses ``python`` and the
``python_script`` executable. Complete :doc:`../install/configuration/python` first.

Inputs
------

Types below describe the calculation script's expected YAML inputs; the teaching
parameter definitions do not declare formal type-validation rules. Each input is
required unless it is connected from an upstream task.

.. dropdown:: demo_squared_numbers ? list[int | float]

   **Type:** ``list[int | float]``. **Required.**

   Non-empty list of squared values.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_squared_numbers:
      - 0
      - 1
      - 4

   .. code-block:: yaml

      demo_squared_numbers:
      - 100
      - 144
      - 196

Outputs
-------

.. list-table::
   :header-rows: 1

   * - Parameter
     - Meaning
   * - ``demo_mean_square``
     - Arithmetic mean of the supplied values.

This schema does not square its input. In the complete demo it consumes the
output of ``square_numbers``. Supply a non-empty list; the script divides by
its length. Scalar floating-point values are rounded in the CLI output table.

Example parameterisations
-------------------------

Copy a fresh demo into an empty working directory:

.. code-block:: console

   hpcflow demo-workflow copy numbers .

For each example below, replace the **entire** ``tasks:`` section at the end of
``numbers/numbers.yaml`` with the displayed block. Keep ``template_components``,
resources and scripts unchanged. Each block runs this schema as a single task,
with explicit inputs so it can be explored independently of the other demo tasks.
The blocks are task selections, not complete standalone workflow templates.
Choose an unused workflow name if repeating an example.

Small sequence
~~~~~~~~~~~~~~

.. literalinclude:: examples/summarise_numbers-1.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name summarise_numbers-example-1 --wait
   hpcflow show -1 --outputs

Expected ``demo_mean_square``: ``1.66666666667``.

Larger sequence
~~~~~~~~~~~~~~~

.. literalinclude:: examples/summarise_numbers-2.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name summarise_numbers-example-2 --wait
   hpcflow show -1 --outputs

Expected ``demo_mean_square``: ``146.666666667``.

Schema definition
-----------------

.. literalinclude:: ../examples/numbers/numbers.yaml
   :language: yaml
   :start-at:     - objective: summarise_numbers
   :end-before: tasks:
   :dedent: 4

Calculation script
------------------

.. literalinclude:: ../examples/numbers/summarise_numbers.py
   :language: python

See :doc:`../user-guide/features/tasks` for the task/schema model and
:doc:`../user-guide/tutorials/parameter-study` for a complete study linking
multiple schemas. Use :doc:`../user-guide/features/sequences` to run several
parameterisations in one submission.
