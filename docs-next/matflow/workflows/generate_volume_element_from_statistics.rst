Generate volume elements from phase statistics
==============================================

**Theme:** :doc:`microstructure`. **Software:** DREAM.3D and supporting Python
packages; a VTK-export task also uses the DAMASK Python tooling.
**Validation:** repository snapshot; no DREAM.3D execution was verified for this page.

Explore how grain statistics and texture inputs become voxelised volume
elements. The template contains three generation cases, with a visualisation/export
task after the first. These are separate task selections in one workflow,
not a sequence that refines the same microstructure.

Task sequence and modelling choices
-----------------------------------

1. Generate a small single-phase volume element on an 8 by 8 by 8 grid using
   primary-phase statistics for aluminium.
2. Run ``visualise_VE_VTK`` to export a generated volume element as a VTK geometry.
3. Generate another volume element on a 128 by 128 by 256 grid with supplied
   orientation data and phase ODF weights.
4. Generate another volume element at that larger grid size using cube/Goss ODF
   presets instead of a supplied orientation list.

The first domain has 512 voxels; each larger case has 4,194,304. Start with the
small case in :doc:`../tasks/generate_volume_element_from_statistics` before
running the full gallery template. The larger domains can require considerably
more memory and computation.

Requirements and preparation
----------------------------

Configure ``dream_3D`` and its ``dream_3D_runner`` executable label, plus the
Python dependencies needed for pipeline generation and output parsing. Configure
the environment required by ``visualise_VE_VTK`` as well. Installing MatFlow does
not install these tools; see :doc:`../install/environments/existing-software`.

Read the :doc:`task-schema guide <../tasks/generate_volume_element_from_statistics>`
for input types, units, defaults and grain-size/ODF settings. In particular,
check orientation-assignment behaviour in your installed version. Newer schemas
can assign supplied orientations directly to grains by default, which differs
from using them to construct an ODF. A small supplied list may be insufficient
for the number of generated grains. Choose the behaviour deliberately before
reusing the supplied-orientation case in this older snapshot.

Run an adapted copy
-------------------

Download the YAML below, review all three cases, and retain only the cases you
intend to run. Keep phase fractions normalised, use consistent length units and
select suitable local or cluster resources. Then submit the adapted file:

.. code-block:: console

   matflow go generate_volume_element_from_statistics.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

The output table summarises each saved ``volume_element``. It does not display
the complete voxel array. Inspect retained DREAM.3D files and exported geometry
using :doc:`../user-guide/workflow-structure` to locate them.

Interpret and adapt
-------------------

Compare domain dimensions, phase assignment, grain-size distributions and
orientation statistics. The realised structure is stochastic; exact grain counts
or identical structures between runs are not guaranteed. Increasing the voxel
count changes spatial resolution, while changing the domain size changes the
statistical sample of microstructure. Treat these as distinct study choices.

Use :doc:`../tasks/generate_volume_element` to compare statistical generation
with Voronoi tessellation. Continue to :doc:`crystal-plasticity` when connecting
a generated volume element to mechanical loading.

Template and source
-------------------

.. include:: _sources/generate_volume_element_from_statistics.rst.inc

.. literalinclude:: ../examples/generate_volume_element_from_statistics.yaml
   :language: yaml
