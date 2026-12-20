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

   .. grid-item-card:: Local workflows
      :link: local-workflows
      :link-type: doc

      Start with small calculations and inspect how tasks pass data.

   .. grid-item-card:: Parameter studies
      :link: parameter-studies
      :link-type: doc

      Compare paired cases and independent combinations in one workflow.

Before running an example
-------------------------

Complete :doc:`../install/configuration/python`, then check the example's additional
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

   local-workflows
   parameter-studies
