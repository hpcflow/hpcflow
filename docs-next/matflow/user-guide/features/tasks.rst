Tasks and task schemas
======================

.. shared-include:: features/tasks-introduction.rst.inc

For individual schema definitions and example parameterisations, browse
:doc:`../../tasks/index`. This page explains the task/schema model and how
tasks connect within a workflow.

Example: an elastic stress–strain curve
---------------------------------------

We will generate a synthetic linear-elastic stress–strain curve and recover its
Young's modulus. This is a teaching model with no plasticity, noise or solver
dependency. It uses custom ``demo_*`` parameters, rather than replacing MatFlow's
production material data classes.

Strain is dimensionless. The supplied modulus is in GPa, while stress is in MPa;
the scripts convert explicitly using 1 GPa = 1000 MPa.

.. raw:: html

   <div class="workflow-map" role="img" aria-label="Generate a synthetic stress strain curve, then fit its elastic modulus">
     <span>Generate curve</span> &rarr; <span>Estimate modulus</span>
   </div>

Continue from :doc:`../first-run` with your copied ``elasticity/`` directory
and verified ``python_env``. The same files are available as a
:download:`versioned example download <../../examples/elasticity.zip>`; extracting
it creates the ``elasticity/`` directory, with no additional launcher script.

Run another workflow from the same working directory:

.. code-block:: console

   matflow go elasticity --name elasticity-tasks --wait
   matflow show -1 --outputs

This creates a new results directory and leaves the copied template and scripts
available for editing. Compare each row of the output table with its producing
task in the template below.

The workflow template is:

.. literalinclude:: ../../examples/elasticity/elasticity.yaml
   :language: yaml


The calculation scripts
-----------------------

.. literalinclude:: ../../examples/elasticity/elastic_response.py
   :language: python
   :caption: elastic_response.py

.. literalinclude:: ../../examples/elasticity/estimate_modulus.py
   :language: python
   :caption: estimate_modulus.py

Expected result
---------------

For a modulus of 70 GPa and maximum strain of 0.002, the generated arrays are:

.. code-block:: text

   demo_strain:     [0.0, 0.001, 0.002]
   demo_stress_mpa: [0.0, 70.0, 140.0]

The second task fits a line through the origin and stores
a modulus of approximately 70 GPa. The table displays ``70``; stored values
retain their full precision. The known input modulus lets us check the workflow's
data exchange.

.. shared-include:: features/tasks-details.rst.inc
