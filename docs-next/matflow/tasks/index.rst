Tasks
=====

Browse tasks by objective: expand an objective to choose a method or
implementation, then inspect its inputs, outputs and example parameterisations.
Each schema page explains what it calculates, its inputs and outputs,
execution requirements, and several example parameterisations. A task schema
defines a reusable calculation; a workflow connects configured tasks and their
data. Use :doc:`../workflows/index` to browse complete workflow examples.

Microstructure and texture
--------------------------

Objectives group related schemas. Method pages describe software requirements
and provide several complete example workflow templates:

.. toctree::
   :maxdepth: 2

   generate_volume_element
   sample_texture

Teaching schemas
----------------

These pages start with the schemas defined inside the getting-started demo.
They include runnable task selections and expected results, with the schema and
script read directly from the versioned demo snapshot.

.. toctree::
   :maxdepth: 1

   elastic_response
   estimate_modulus

Catalogue sources
-----------------

.. toctree::
   :maxdepth: 1

   sources

Other application schemas
-------------------------

This is an initial curated catalogue, not a complete inventory. See
:doc:`../reference/catalogue` for the application's built-in component sources.
Schemas available in an installed release can differ from this preview.

To understand how schemas are selected and connected, read
:doc:`../user-guide/features/tasks`. Complete the :ref:`quick setup <quick-setup>`
before running the examples on a schema page.
