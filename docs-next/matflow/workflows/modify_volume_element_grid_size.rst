Resample a volume element on a finer grid
=========================================

**Theme:** :doc:`microstructure`. **Software:** DAMASK's Python package and ``damask_parse``.
**Validation:** the YAML and task selectors were checked against the recorded
source revision. This page does not report a verified execution.

Generate one microstructure, export it, resample its grid and export the result.
This illustrates geometry modification without rerunning the seed generation or
solving a mechanical loading problem.

Task sequence
-------------

1. ``generate_microstructure_seeds_from_random`` creates four aluminium seeds.
2. ``generate_volume_element_from_voronoi`` generates an 8 by 8 by 8 grid.
3. ``visualise_VE_VTK`` exports the original geometry.
4. ``modify_VE_grid_size`` changes the grid to 16 by 16 by 16.
5. A second ``visualise_VE_VTK`` exports the modified geometry.

Prepare the example
-------------------

Configure the ``damask_parse`` required by generation, modification and
export. No DREAM.3D or DAMASK mechanical solve is part of this template. The
physical domain remains the unit cube; ``new_grid_size`` changes voxel counts.
See :doc:`../tasks/generate_volume_element_from_voronoi` for generation inputs.

Download the template below into a writable directory and configure the required
environments using :doc:`../install/environments/existing-software`. Review your local or cluster
resource settings before submission; see :doc:`../install/configuration/local-and-cluster`.

.. code-block:: console

   matflow go modify_volume_element_grid_size.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for another submission. The output
table summarises structured values; inspect saved parameters and retained files
using :doc:`../user-guide/workflow-structure` when you need the full data.

Interpret and adapt
-------------------

Compare the original and modified exports: the finer grid contains eight times
as many voxels. Resampling a coarse geometry does not recover sub-voxel features
that were absent from the original. It is different from generating the same
seed positions directly on a finer grid or demonstrating solver convergence.

Change ``new_grid_size`` while keeping the original seed and grid parameters
fixed to explore resampling. Keep phase and material labels consistent when
passing the modified output into another task.

Template and source
-------------------

.. include:: _sources/modify_volume_element_grid_size.rst.inc

.. literalinclude:: ../examples/modify_volume_element_grid_size.yaml
   :language: yaml
