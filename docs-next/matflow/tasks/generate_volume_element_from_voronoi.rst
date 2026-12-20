Generate a volume element with Voronoi tessellation
===================================================

**Schema:** ``generate_volume_element_from_voronoi``
(objective ``generate_volume_element``, method ``from_voronoi``).

Partition a voxel grid around microstructure seed positions. The examples create
random seed positions with the ``microstructure_seeds::from_random`` parameter
constructor, then pass them to the Voronoi schema. Randomness belongs to the seed
constructor; the schema can also consume a previously generated seed parameter.
See :doc:`generate_volume_element` to compare this method with DREAM.3D.

Requirements
------------

Register ``damask_parse`` with the ``python_script`` executable. Its Python
installation must contain MatFlow, DAMASK's Python package, NumPy and
``damask_parse``. This calculation uses DAMASK's Python grid operations; the
schema does not invoke the ``DAMASK_grid`` mechanical solver or DREAM.3D.

Configure the environment using :doc:`../install/environments/existing-software` and check your
execution resources before submitting. The examples use the configured scheduler
and resource defaults. A verified ``python`` alone does not establish that
``damask_parse`` is ready.

Inputs and defaults
-------------------

Expand an input to see its declared type, shape constraints, task default and
example input entries. These panels reuse the parameter definitions and value
class annotations from the same source snapshot as the schema. Parameter-wide
constraints can be broader than this method's requirements; the guidance below
uses three-dimensional examples. A ``null`` task default is shown separately
from any parameter-level validation.

.. container:: task-input-docs

   .. include:: _sources/inputs-generate_volume_element_from_voronoi.rst.inc

The random seed constructor accepts ``num_seeds``, ``box_size`` and
``phase_label``, with optional ``random_seed`` and ``orientations``. Here the
physical domain is a unit cube, with no length unit attached to the numbers.
If orientations are omitted, the seed parameter creates random orientations.
``random_seed`` fixes the generated seed positions; it does not by itself fix
the separately generated orientations, so it is not a complete reproducibility
control for every part of the returned volume element.

Example parameterisations
-------------------------

Each download is a complete single-task workflow. The input selections have
been checked against the pinned schema and seed-constructor source. Execution
with DAMASK and ``damask_parse`` has not been verified for this documentation
change; no exact microstructure or grain count is promised.

Four random seeds on a small grid
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use this small case to check integration. The 8 by 8 by 8 grid has 512 voxels.
Some seed regions may be poorly resolved; this is not a resolution study.

:download:`Download the four-seed example <examples/volume-voronoi-4-seeds.yaml>`

.. literalinclude:: examples/volume-voronoi-4-seeds.yaml
   :language: yaml

.. code-block:: console

   matflow go volume-voronoi-4-seeds.yaml --wait
   matflow show -1 --outputs

More seeds on a finer grid
~~~~~~~~~~~~~~~~~~~~~~~~~~

Keep the unit-cube domain and increase to 32 seeds on a 32 by 32 by 32 grid.
This changes both the seed density and spatial resolution: it is a different
microstructure case, not a controlled grid-convergence comparison. To study
resolution alone, keep the seed parameter fixed and vary only ``VE_grid_size``.

:download:`Download the 32-seed example <examples/volume-voronoi-32-seeds.yaml>`

.. literalinclude:: examples/volume-voronoi-32-seeds.yaml
   :language: yaml

.. code-block:: console

   matflow go volume-voronoi-32-seeds.yaml --wait
   matflow show -1 --outputs

Outputs and checks
------------------

The ``volume_element`` output contains the grid size, physical size,
voxel-to-material assignments, phase labels and orientations. Check that the
output exists and its grid and domain dimensions match the inputs. Inspect
whether the grain regions are adequately resolved for your intended use.
The CLI summarises structured data rather than printing the full voxel grid.

This schema does not itself request a VTK output file. Add a visualisation task
when you need an exported geometry; the generation output is a parameter for
subsequent tasks. For execution failures, use ``matflow show -1 -f`` and consult
:doc:`../user-guide/workflow-structure` for the logs.

Schema definition
-----------------

.. literalinclude:: _sources/generate_volume_element_from_voronoi.yaml
   :language: yaml

Calculation script
------------------

.. literalinclude:: _sources/scripts/damask/generate_volume_element_voronoi.py
   :language: python

:download:`Seed parameter and constructors <_sources/param_classes/seeds.py>`.
See :doc:`sources` for the snapshot revision and validation scope.
