Texture and orientations
========================

Use an orientation-sampling workflow when you want to study texture before
constructing a spatial microstructure. The current example uses MATLAB and MTEX
to sample orientations and plot pole figures.

Orientation samples and voxelised volume elements are different outputs. When
connecting sampling to generation, decide whether supplied orientations should
be assigned directly to grains or used to construct a distribution; see
:doc:`../tasks/generate_volume_element_from_statistics`.

.. toctree::
   :maxdepth: 1

   sample_texture_random

   sample_texture_model_ODF
   sample_texture_CTF_file

Return to :doc:`index` to choose another theme.
