Sequences and repeats
=====================

.. shared-include:: features/sequences-introduction.rst.inc

Example: modulus and strain range
---------------------------------

Continue from :doc:`parameters` with an unmodified copy of the ``elasticity/``
demo used in :doc:`tasks`. Edit only the copied template; its calculation scripts
remain unchanged. Each submission saves its own template and results.
We vary the prescribed Young's modulus and the maximum strain. Every generated curve is passed to its own modulus-estimation element.

Open ``elasticity/elasticity.yaml``. Under ``tasks:``, replace the **entire first list
item** with the following. Keep the remaining tasks unchanged. In particular,
remove the fixed values for the two varying inputs; keep the fixed point count:

.. literalinclude:: ../../examples/elasticity/paired.yaml
   :language: yaml

The two sequences share nesting order zero, producing two elements per task.
Save the template and run from the directory containing ``elasticity/``:

.. code-block:: console

   matflow go elasticity --name elasticity-paired --wait
   matflow show -1 --outputs

Inspect the paired cases
------------------------

.. list-table::
   :header-rows: 1

   * - Modulus (GPa)
     - Maximum strain
     - Final stress (MPa)
     - Fitted modulus (GPa)
   * - 70
     - 0.002
     - 140
     - 70
   * - 210
     - 0.004
     - 840
     - 210

Each curve still has three strain samples. Those samples belong to one
list-valued parameter; they are not additional workflow elements.

Run all combinations
--------------------

To combine every value of the first input with every value of the second,
change the second sequence's ``nesting_order`` to ``1``. The first task in
``elasticity/elasticity.yaml`` now reads:

.. literalinclude:: ../../examples/elasticity/combined.yaml
   :language: yaml

.. code-block:: console

   matflow go elasticity --name elasticity-combined --wait
   matflow show -1 --outputs

There are now four elements per task.
The fitted moduli are 70, 70, 210 and 210 GPa: each modulus is tested at both strain ranges.

Read the element column in the output table: the final task now has four
element rows for its scalar result. ``matflow show -1 -f`` also shows progress
across the tasks. Use the preceding paired/combined values to check that your
nesting settings produced the intended cases.

The snippets above are complete **first-task replacements**, not standalone
workflow templates. Both variants use the same ``elasticity/elasticity.yaml`` file;
the different ``--name`` values identify their separate saved workflows.

.. shared-include:: features/sequences-details.rst.inc
