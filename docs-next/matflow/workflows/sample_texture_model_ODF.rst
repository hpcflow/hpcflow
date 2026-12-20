Sample a mixture of model texture components
============================================

**Theme:** :doc:`texture`. **Software:** MATLAB and MTEX.
**Validation:** the YAML and task selectors were checked against the recorded
source revision. This page does not report a verified execution.

Build a prescribed orientation distribution from two unimodal components and a
uniform background, sample it, and inspect pole figures. Use this when you have
a model texture rather than a measured EBSD file.

Task sequence
-------------

1. ``sample_texture_from_model_ODF_mtex`` samples 1000 orientations with hexagonal
   crystal symmetry and orthorhombic specimen symmetry.
2. ``visualise_orientations_pole_figure_mtex`` plots three hexagonal pole
   directions with contours enabled.

Prepare the example
-------------------

Configure ``matlab`` with the executable labels and MTEX functions selected
by both schemas. The ODF mixture has component fractions 0.4, 0.3 and 0.3: two
unimodal components and a uniform contribution. Review how the installed MTEX
script interprets Euler angles, Miller directions and halfwidths before adapting
the component definitions.

Download the template below into a writable directory and configure the required
environments using :doc:`../install/environments/existing-software`. Review your local or cluster
resource settings before submission; see :doc:`../install/configuration/local-and-cluster`.

.. code-block:: console

   matflow go sample_texture_model_ODF.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for another submission. The output
table summarises structured values; inspect saved parameters and retained files
using :doc:`../user-guide/workflow-structure` when you need the full data.

Interpret and adapt
-------------------

The component fractions sum to one. Compare the sampled pole figures with the
intended component centres and spreads; finite sampling can change their visual
appearance. Vary a halfwidth or mixture fraction while keeping the sample size
fixed to distinguish changes to the model from sampling variability.

Use :doc:`sample_texture_random` as a contrasting random-texture example, or
:doc:`sample_texture_CTF_file` when your starting point is measured EBSD data.

Template and source
-------------------

.. include:: _sources/sample_texture_model_ODF.rst.inc

.. literalinclude:: ../examples/sample_texture_model_ODF.yaml
   :language: yaml
