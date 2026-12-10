Sequences and repeats
=====================

.. shared-include:: features/sequences-introduction.rst.inc

Example: starting value and step
--------------------------------

Continue from :doc:`parameters` with an unmodified copy of the ``numbers/``
demo used in :doc:`tasks`. Edit only the copied template; its calculation scripts
remain unchanged. Each submission saves its own template and results.
We vary the starting value and step of the number generator. The two later tasks process each generated list separately.

Open ``numbers/numbers.yaml``. Under ``tasks:``, replace the **entire first list
item** with the following. Keep the remaining tasks unchanged. In particular,
remove the fixed values for the two varying inputs; keep the fixed count:

.. literalinclude:: ../../examples/numbers/paired.yaml
   :language: yaml

The two sequences share nesting order zero, producing two elements per task.
Save the template and run from the directory containing ``numbers/``:

.. code-block:: console

   hpcflow go numbers --name numbers-paired --wait
   hpcflow show -1 --outputs

Inspect the paired cases
------------------------

.. list-table::
   :header-rows: 1

   * - Start
     - Step
     - Generated numbers
     - Mean square
   * - 0
     - 1
     - [0, 1, 2]
     - 5/3
   * - 10
     - 2
     - [10, 12, 14]
     - 440/3

Each generated list is one parameter value. The paired sequences produce two
elements in each task, rather than six scalar-valued elements.

Run all combinations
--------------------

To combine every value of the first input with every value of the second,
change the second sequence's ``nesting_order`` to ``1``. The first task in
``numbers/numbers.yaml`` now reads:

.. literalinclude:: ../../examples/numbers/combined.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name numbers-combined --wait
   hpcflow show -1 --outputs

There are now four elements per task.
The input pairs are (0, 1), (0, 2), (10, 1), and (10, 2). Their mean squares are 5/3, 20/3, 365/3, and 440/3.

Read the element column in the output table: the final task now has four
element rows for its scalar result. ``hpcflow show -1 -f`` also shows progress
across the tasks. Use the preceding paired/combined values to check that your
nesting settings produced the intended cases.

The snippets above are complete **first-task replacements**, not standalone
workflow templates. Both variants use the same ``numbers/numbers.yaml`` file;
the different ``--name`` values identify their separate saved workflows.

.. shared-include:: features/sequences-details.rst.inc
