Generate numbers
================

**Schema:** ``generate_numbers``

Create an arithmetic sequence from a starting value, spacing and count.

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

.. dropdown:: demo_start ? int | float

   **Type:** ``int | float``. **Required.**

   First value.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_start: 0

   .. code-block:: yaml

      demo_start: 10

.. dropdown:: demo_step ? int | float

   **Type:** ``int | float``. **Required.**

   Spacing between consecutive values.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_step: 1

   .. code-block:: yaml

      demo_step: 2

.. dropdown:: demo_count ? int

   **Type:** ``int``. **Required.**

   Number of values; must be at least one.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_count: 3

Outputs
-------

.. list-table::
   :header-rows: 1

   * - Parameter
     - Meaning
   * - ``demo_numbers``
     - The generated list, in sequence order.

Inputs have no defaults in this schema: provide all three values. The script
checks the count is positive; use an integer count.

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

Unit spacing
~~~~~~~~~~~~

.. literalinclude:: examples/generate_numbers-1.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name generate_numbers-example-1 --wait
   hpcflow show -1 --outputs

Expected ``demo_numbers``: ``[0, 1, 2]``.

Offset with wider spacing
~~~~~~~~~~~~~~~~~~~~~~~~~

.. literalinclude:: examples/generate_numbers-2.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name generate_numbers-example-2 --wait
   hpcflow show -1 --outputs

Expected ``demo_numbers``: ``[10, 12, 14]``.

Schema definition
-----------------

.. literalinclude:: ../examples/numbers/numbers.yaml
   :language: yaml
   :start-at:     - objective: generate_numbers
   :end-before:     - objective: square_numbers
   :dedent: 4

Calculation script
------------------

.. literalinclude:: ../examples/numbers/generate_numbers.py
   :language: python

See :doc:`../user-guide/features/tasks` for the task/schema model and
:doc:`../user-guide/tutorials/parameter-study` for a complete study linking
multiple schemas. Use :doc:`../user-guide/features/sequences` to run several
parameterisations in one submission.
