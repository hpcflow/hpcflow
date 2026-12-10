Change an input and run again
=============================

Continue from :doc:`first-run` with your copied ``elasticity/`` directory.
Keep the first run's result directory for comparison.

Edit the copied template
------------------------

Open ``elasticity/elasticity.yaml``. Change ``demo_youngs_modulus_gpa: 70`` to ``demo_youngs_modulus_gpa: 210``
under the first task's ``inputs``.
Keep the remaining inputs, tasks and scripts unchanged. Editing the copy leaves
the installed demo and the previous run's saved template unchanged.

Run the changed case
--------------------

From the directory containing ``elasticity/``:

.. code-block:: console

   matflow go elasticity --name elasticity-changed --wait
   matflow show -1 --outputs

The explicit name gives this run a different output directory. Choose another
unused name if you repeat this exercise.

Compare the results
-------------------

The strains remain ``[0.0, 0.001, 0.002]``; the stresses become
``[0.0, 210.0, 420.0]`` MPa. The fitted modulus is about ``210`` GPa.
Tripling the prescribed modulus triples stress at the same strain.

Each task receives the preceding task's saved outputs, so this one input change
propagates through the workflow. Use :doc:`workflow-structure` to find both runs'
saved templates and results. Restore the original input before following the
feature examples, which start from the unmodified demo.

Continue with :doc:`features/tasks`, :doc:`features/parameters` and
:doc:`features/sequences`, or try :doc:`tutorials/parameter-study` to compare
several cases in one submission.
