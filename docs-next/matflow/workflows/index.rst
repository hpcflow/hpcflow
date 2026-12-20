Workflows
=========

Browse complete examples by theme. Each workflow page explains the goal, the
task sequence, software requirements, inputs to adapt and results to inspect.
Use :doc:`../tasks/index` for details of individual schemas and their
parameterisations, or :doc:`../user-guide/tutorials/index` for guided exercises.

Choose a theme
--------------

.. grid:: 1 2 2 2
   :gutter: 3

   .. grid-item-card:: Learning and verification
      :link: learning
      :link-type: doc

      Run a materials calculation using Python, without an external solver.

   .. grid-item-card:: Microstructure generation
      :link: microstructure
      :link-type: doc

      Build voxelised volume elements from phase and grain statistics.

   .. grid-item-card:: Texture and orientations
      :link: texture
      :link-type: doc

      Sample orientation distributions and inspect them with pole figures.

   .. grid-item-card:: Crystal plasticity
      :link: crystal-plasticity
      :link-type: doc

      Connect microstructure generation, constitutive modelling and result extraction.

   .. grid-item-card:: Uncertainty quantification
      :link: uncertainty
      :link-type: doc

      Study repeated analyses, grouping and nested sampling loops.

   .. grid-item-card:: Experimental data
      :link: experimental-data
      :link-type: doc

      Import tensile-test measurements with explicit parsing and unit settings.

   .. grid-item-card:: Calibration and fitting
      :link: calibration
      :link-type: doc

      Explore an iterative fitting loop using a synthetic model.

   .. grid-item-card:: Phase-field modelling
      :link: phase-field
      :link-type: doc

      Evolve an initial microstructure with CIPHER and inspect saved fields.

   .. grid-item-card:: Reduced-order models
      :link: reduced-order-models
      :link-type: doc

      Generate a crystal-plasticity response campaign for subsequent model training.

Before running an example
-------------------------

Complete the :ref:`quick setup <quick-setup>`, then check the example's additional
software and input-data requirements. The Python-only teaching workflows are
the shortest route to a first result. External solver examples require their
named execution environments and appropriate local or cluster resources.

The gallery combines versioned teaching bundles and curated repository
snapshots. Each page states what has been checked. A source snapshot is not a
claim that the workflow has been executed on your machine or with your solver
version. Keep the original template and change a copy for your study.

.. toctree::
   :hidden:
   :maxdepth: 2

   learning
   microstructure
   texture
   crystal-plasticity
   uncertainty
   experimental-data
   calibration
   phase-field
   reduced-order-models
