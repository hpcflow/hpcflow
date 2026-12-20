Square numbers
==============

**Schema:** ``square_numbers``

Square each value in a list, preserving its length and order.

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

.. dropdown:: demo_numbers ? list[int | float]

   **Type:** ``list[int | float]``. **Required.**

   List of numbers to square.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_numbers:
      - 0
      - 1
      - 2

   .. code-block:: yaml

      demo_numbers:
      - -2
      - 0
      - 3

Outputs
-------

.. list-table::
   :header-rows: 1

   * - Parameter
     - Meaning
   * - ``demo_squared_numbers``
     - Elementwise squares of the input list.

The whole list is one parameter value for one task element. To run separate
cases, use sequences rather than treating the entries as workflow elements.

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

Non-negative values
~~~~~~~~~~~~~~~~~~~

.. literalinclude:: examples/square_numbers-1.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name square_numbers-example-1 --wait
   hpcflow show -1 --outputs

Expected ``demo_squared_numbers``: ``[0, 1, 4]``.

Signed values
~~~~~~~~~~~~~

.. literalinclude:: examples/square_numbers-2.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name square_numbers-example-2 --wait
   hpcflow show -1 --outputs

Expected ``demo_squared_numbers``: ``[4, 0, 9]``.

Schema definition
-----------------

.. literalinclude:: ../examples/numbers/numbers.yaml
   :language: yaml
   :start-at:     - objective: square_numbers
   :end-before:     - objective: summarise_numbers
   :dedent: 4

Calculation script
------------------

.. literalinclude:: ../examples/numbers/square_numbers.py
   :language: python

See :doc:`../user-guide/features/tasks` for the task/schema model and
:doc:`../user-guide/tutorials/parameter-study` for a complete study linking
multiple schemas. Use :doc:`../user-guide/features/sequences` to run several
parameterisations in one submission.
