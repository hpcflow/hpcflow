Compare number-generation cases
===============================

How does changing the starting value and spacing affect the mean square?
This study compares two inputs independently in one workflow and checks the
results against the calculation's expected behaviour.

Prepare a fresh study
---------------------

Complete :doc:`../getting-started`. In a new, empty working directory, copy a
fresh demo so earlier edits do not affect this study:

.. code-block:: console

   hpcflow demo-workflow copy numbers .

Define the cases
----------------

Open ``numbers/numbers.yaml``. Under ``tasks:``, replace the **entire first list
item** with the following; keep all later tasks and scripts unchanged. This
removes the fixed values for the two varying inputs and keeps the point count.

.. literalinclude:: ../../examples/numbers/combined.yaml
   :language: yaml

Different nesting orders request every combination of the two sequences. Each
case produces its own list of values; the later tasks process each case
separately. See :doc:`../features/sequences` to compare this with paired inputs.

Run and interpret
-----------------

.. code-block:: console

   hpcflow go numbers --name numbers-study --wait
   hpcflow show -1 --outputs

Expect four elements per task. Read the task and element columns together to
connect each case to its result. Choose another unused workflow name if rerunning.

Each generated list is one input value passed through squaring and averaging.
Comparing all combinations separates the effect of the starting value from that
of the spacing. Expect mean squares of 5/3, 20/3, 365/3 and 440/3 for the four
(start, step) pairs (0, 1), (0, 2), (10, 1) and (10, 2).

If an output is unset, inspect status with ``hpcflow show -1 -f`` and consult
:doc:`../workflow-structure` for the execution logs. Keep the submitted template
with the results so the input combinations remain available for comparison.

As an exercise, predict the result for a third sequence value before adding it.
How many cases will the two sequences produce now? Use
:doc:`../features/parameters` for the input/output model and
:doc:`../workflow-design` when adapting this structure to your own calculations.
