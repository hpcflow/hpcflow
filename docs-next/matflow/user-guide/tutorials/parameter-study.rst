Compare elastic responses
=========================

Does the fitted modulus depend on the strain range for a linear elastic material?
This study compares two inputs independently in one workflow and checks the
results against the calculation's expected behaviour.

Prepare a fresh study
---------------------

Complete :doc:`../getting-started`. In a new, empty working directory, copy a
fresh demo so earlier edits do not affect this study:

.. code-block:: console

   matflow demo-workflow copy elasticity .

Define the cases
----------------

Open ``elasticity/elasticity.yaml``. Under ``tasks:``, replace the **entire first list
item** with the following; keep all later tasks and scripts unchanged. This
removes the fixed values for the two varying inputs and keeps the point count.

.. literalinclude:: ../../examples/elasticity/combined.yaml
   :language: yaml

Different nesting orders request every combination of the two sequences. Each
case produces its own list of values; the later tasks process each case
separately. See :doc:`../features/sequences` to compare this with paired inputs.

Run and interpret
-----------------

.. code-block:: console

   matflow go elasticity --name elasticity-study --wait
   matflow show -1 --outputs

Expect four elements per task. Read the task and element columns together to
connect each case to its result. Choose another unused workflow name if rerunning.

Each modulus is tested at both maximum strains. The fitted values should be
70, 70, 210 and 210 GPa: changing strain range changes the final stress, while
the slope remains the prescribed modulus. This verifies the teaching calculation
for a linear constitutive law; it does not validate a real material model or
establish that a real material remains elastic over either strain range.

If an output is unset, inspect status with ``matflow show -1 -f`` and consult
:doc:`../workflow-structure` for the execution logs. Keep the submitted template
with the results so the input combinations remain available for comparison.

As an exercise, predict the result for a third sequence value before adding it.
How many cases will the two sequences produce now? Use
:doc:`../features/parameters` for the input/output model and
:doc:`../workflow-design` when adapting this structure to your own calculations.
