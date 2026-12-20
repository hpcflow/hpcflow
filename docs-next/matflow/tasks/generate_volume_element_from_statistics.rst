Generate a volume element from phase statistics
===============================================

**Schema:** ``generate_volume_element_from_statistics``
(objective ``generate_volume_element``, method ``from_statistics``).

Generate a voxelised polycrystalline volume element with DREAM.3D, using phase
fractions, grain-size distributions and optional texture. The output is a
``volume_element`` parameter that can be passed to visualisation or simulation
tasks. This page covers statistical generation; Voronoi tessellation and
extrusion are different methods with different inputs. Compare the documented
methods under :doc:`generate_volume_element`.

Requirements
------------

Install DREAM.3D with a ``PipelineRunner`` compatible with the generated JSON
pipeline and register ``dream_3D``. That environment must expose the
``dream_3D_runner`` executable label. The input-file generator and output parser
also need their Python dependencies, including NumPy, h5py and ``damask_parse``,
available where those scripts run. Installing MatFlow or configuring
``python`` alone does not provide DREAM.3D.

See :doc:`../install/environments/existing-software` for environment registration and
:doc:`../install/configuration/local-and-cluster` for local or cluster resources. These examples
use your configured execution resources; check scheduler and core settings
before submission.

Inputs and defaults
-------------------

Expand an input to see its declared type, shape constraints, task default and
example input entries. These panels reuse the parameter definitions and value
class annotations from the same source snapshot as the schema. Parameter-wide
constraints can be broader than this method's requirements; the guidance below
uses three-dimensional examples. A ``null`` task default is shown separately
from any parameter-level validation.

.. container:: task-input-docs

   .. include:: _sources/inputs-generate_volume_element_from_statistics.rst.inc

Use a consistent length unit for ``size``, ``resolution`` and grain diameters;
the examples do not attach a physical unit to the numerical lengths. Supply
positive integer voxel counts and either ``size`` or ``resolution``. Avoid
specifying both: the generator uses explicit ``resolution`` when present.

For the primary phases shown here, provide ``type``, ``name``,
``crystal_structure``, ``volume_fraction`` and ``size_distribution``. Volume
fractions across all phases must sum to one. The generator supports ``cubic``
and ``hexagonal`` crystal structures.

Within ``size_distribution``, provide ``ESD_log_stddev``, exactly one of
``ESD_mean`` or ``ESD_log_mean``, and exactly one of ``num_bins`` or
``bin_step_size``. ESD means equivalent spherical diameter. The log standard
deviation describes the spread in log diameter, not an absolute diameter spread.

Example parameterisations
-------------------------

Each download below is a complete, single-task workflow template. Save it in a
writable working directory and run it after configuring the required software.
These examples have been checked against the schema and reviewed alongside
the pipeline generator;
DREAM.3D execution has not been verified as part of this documentation change.
Generated grain counts and orientations are stochastic, so no exact
microstructure is promised.

A small single-phase check
~~~~~~~~~~~~~~~~~~~~~~~~~~

Start with a small grid to check the software integration before increasing the
workload. An 8 by 8 by 8 grid contains 512 voxels; such a coarse grid is for
checking setup, not establishing a resolved or representative microstructure.

:download:`Download the small example <examples/volume-statistics-basic.yaml>`

.. literalinclude:: examples/volume-statistics-basic.yaml
   :language: yaml

.. code-block:: console

   matflow go volume-statistics-basic.yaml --wait
   matflow show -1 --outputs

A finer grid at the same physical size
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Keep the domain size and grain statistics fixed while increasing the grid to
32 by 32 by 32. Voxel spacing falls from 0.125 to 0.03125 in each direction,
with 64 times as many voxels. Memory and runtime requirements increase; this is
not a promise of a particular grain count or of identical grains between runs.

:download:`Download the finer-grid example <examples/volume-statistics-finer-grid.yaml>`

.. literalinclude:: examples/volume-statistics-finer-grid.yaml
   :language: yaml

.. code-block:: console

   matflow go volume-statistics-finer-grid.yaml --wait
   matflow show -1 --outputs

Texture from cube and Goss presets
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Add two ODF components to the phase statistics. The preset names select cube and
Goss orientations; their ``weight`` and ``sigma`` values control their ODF
contributions. These weights are ODF settings, not phase volume fractions or
guaranteed fractions of the generated grains.

:download:`Download the textured example <examples/volume-statistics-texture.yaml>`

.. literalinclude:: examples/volume-statistics-texture.yaml
   :language: yaml

.. code-block:: console

   matflow go volume-statistics-texture.yaml --wait
   matflow show -1 --outputs

This example leaves ``orientations`` unset and makes the ODF-based intent explicit
with ``assign_orientations_directly: false``. When you supply an orientation list,
the default ``true`` assigns that list in order to the first phase's grains in
the returned parameter. You must provide at least as many orientations as those
grains require. Set it to ``false`` to retain DREAM.3D's generated orientations
in the returned parameter instead. This choice does not rewrite retained
DREAM.3D files, so distinguish the parsed parameter from the original file data.

Outputs and checks
------------------

The schema returns ``volume_element``, containing grid and size information,
voxel-to-material assignments, phase labels and orientations. It also requests
retention of the DREAM.3D HDF5 and XDMF files. The output table summarises this
structured parameter; it does not display the complete voxel grid.

Check task success with ``matflow show -1 -f``, then locate retained files using
:doc:`../user-guide/workflow-structure`. Inspect whether the domain size, grid,
phase fractions and grain-size/texture statistics meet your intended study.
A successful solver run alone does not establish statistical representativeness
or adequate spatial resolution.

The workflow gallery's :doc:`../workflows/generate_volume_element_from_statistics`
shows generation combined with visualisation and additional texture inputs.
For a separate orientation-sampling task, see :doc:`sample_texture_random_mtex`.

Schema definition
-----------------

.. literalinclude:: _sources/generate_volume_element_from_statistics.yaml
   :language: yaml

:download:`Pipeline generator <_sources/scripts/dream_3D/generate_volume_element_statistics.py>`
and :download:`output parser <_sources/scripts/dream_3D/parse_dream_3D_volume_element.py>`.
See :doc:`sources` for snapshot provenance and validation limits.
