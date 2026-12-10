Change an input and run again
=============================

Continue from :doc:`first-run` with your copied ``numbers/`` directory.
Keep the first run's result directory for comparison.

Edit the copied template
------------------------

Open ``numbers/numbers.yaml``. Change ``demo_step: 1`` to ``demo_step: 2`` under the first task's ``inputs``.
Keep the remaining inputs, tasks and scripts unchanged. Editing the copy leaves
the installed demo and the previous run's saved template unchanged.

Run the changed case
--------------------

From the directory containing ``numbers/``:

.. code-block:: console

   hpcflow go numbers --name numbers-changed --wait
   hpcflow show -1 --outputs

The explicit name gives this run a different output directory. Choose another
unused name if you repeat this exercise.

Compare the results
-------------------

The generated numbers become ``[0, 2, 4]`` and their squares become
``[0, 4, 16]``. The mean square is now 20/3 (about ``6.66666666667``),
four times the original 5/3: doubling every number quadruples its square.

Each task receives the preceding task's saved outputs, so this one input change
propagates through the workflow. Use :doc:`workflow-structure` to find both runs'
saved templates and results. Restore the original input before following the
feature examples, which start from the unmodified demo.

Continue with :doc:`features/tasks`, :doc:`features/parameters` and
:doc:`features/sequences`, or try :doc:`tutorials/parameter-study` to compare
several cases in one submission.
