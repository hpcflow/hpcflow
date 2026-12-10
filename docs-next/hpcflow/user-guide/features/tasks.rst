Tasks and task schemas
======================

.. shared-include:: features/tasks-introduction.rst.inc

For individual schema definitions and example parameterisations, browse
:doc:`../../tasks/index`. This page explains the task/schema model and how
tasks connect within a workflow.

Example: a number-processing pipeline
-------------------------------------

We will generate three numbers, square them, and calculate the mean of their
squares. There are no domain-specific dependencies. The same schemas will later
run for several choices of starting value and step.

.. raw:: html

   <div class="workflow-map" role="img" aria-label="Generate numbers, square them, then calculate their mean">
     <span>Generate numbers</span> &rarr; <span>Square numbers</span> &rarr; <span>Mean square</span>
   </div>

Continue from :doc:`../first-run` with your copied ``numbers/`` directory
and verified ``python_env``. The same files are available as a
:download:`versioned example download <../../examples/numbers.zip>`; extracting
it creates the ``numbers/`` directory, with no additional launcher script.

Run another workflow from the same working directory:

.. code-block:: console

   hpcflow go numbers --name numbers-tasks --wait
   hpcflow show -1 --outputs

This creates a new results directory and leaves the copied template and scripts
available for editing. Compare each row of the output table with its producing
task in the template below.

The workflow template is:

.. literalinclude:: ../../examples/numbers/numbers.yaml
   :language: yaml


The calculation scripts
-----------------------

.. literalinclude:: ../../examples/numbers/generate_numbers.py
   :language: python
   :caption: generate_numbers.py

.. literalinclude:: ../../examples/numbers/square_numbers.py
   :language: python
   :caption: square_numbers.py

.. literalinclude:: ../../examples/numbers/summarise_numbers.py
   :language: python
   :caption: summarise_numbers.py

Expected result
---------------

The generated numbers are ``[0, 1, 2]``; their squares are ``[0, 1, 4]``.
The last task stores ``demo_mean_square = 1.6666666666666667``, which is 5/3.
The table displays the mean square as ``1.66666666667``. Each task has one
element, even though its input or output may contain a list.

.. shared-include:: features/tasks-details.rst.inc
