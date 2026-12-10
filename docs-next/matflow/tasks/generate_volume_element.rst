Generate volume element
=======================

**Objective:** ``generate_volume_element``.

Create a voxelised microstructure and return a ``volume_element`` parameter.
Choose the method according to the information you start with and the software
available on your machine. Expand this objective in the sidebar to browse its
individual schema pages and example parameterisations.

.. list-table::
   :header-rows: 1

   * - Method
     - Starting information
     - Software
   * - :doc:`Random Voronoi <generate_volume_element_from_voronoi>`
     - Seed count and domain size, or an existing set of seed positions.
     - DAMASK's Python package and ``damask_parse``.
   * - :doc:`Phase statistics <generate_volume_element_from_statistics>`
     - Phase fractions, grain-size distributions and optional ODF settings.
     - DREAM.3D and its pipeline generator/parser dependencies.

Random Voronoi partitions space around seed positions. It does not target the
phase and grain-size statistics used by the DREAM.3D method. The two methods
share an output parameter type, but represent different modelling choices.

.. toctree::
   :maxdepth: 1

   Random Voronoi <generate_volume_element_from_voronoi>
   Phase statistics (DREAM.3D) <generate_volume_element_from_statistics>

The built-in schema collection also contains other methods, including extrusion
and dual-phase orientation handling. Their dedicated guides have not yet been
added to this curated catalogue; see :doc:`../reference/catalogue` for the source
inventory. Method identifiers and available inputs can vary by installed version.

For the distinction between an objective, method and implementation, read
:doc:`../user-guide/features/tasks`. See :doc:`../workflows/index` for complete
workflows connecting these calculations to other tasks.
