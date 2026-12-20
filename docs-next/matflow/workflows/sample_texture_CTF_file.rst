Sample texture from a CTF measurement
=====================================

**Theme:** :doc:`texture`. **Software:** MATLAB, MTEX and a CTF data file.
**Validation:** the YAML and task selectors were checked against the recorded
source revision. This page does not report a verified execution.

Estimate a texture from an EBSD measurement, draw orientation samples and plot
pole figures. This introduces experimental data, phase selection and reference
frame handling into the texture workflow.

Task sequence
-------------

1. ``sample_texture_from_CTF_file_mtex`` reads a CTF dataset and samples 1000
   orientations from the selected aluminium phase.
2. ``visualise_orientations_pole_figure_mtex`` plots [001], [101] and [111]
   directions for cubic crystal symmetry.

Prepare the example
-------------------

The template uses ``<<demo_data_file:texture_Al.ctf>>``. Confirm that the demo
data are available to your installation, or replace ``CTF_file_path`` with the
path to a suitable measurement. The data file is not embedded in this YAML.
For cluster execution, use a path accessible where the sampling task runs.

Configure ``matlab`` and review ``EBSD_phase``, specimen symmetry and
``EBSD_reference_frame_transformation`` for your data. The snapshot requests
``convertEuler2SpatialReferenceFrame`` and leaves ``EBSD_rotation`` unset;
those choices must match the measurement convention, not merely allow a run
to finish.

Download the template below into a writable directory and configure the required
environments using :doc:`../install/environments/existing-software`. Review your local or cluster
resource settings before submission; see :doc:`../install/configuration/local-and-cluster`.

.. code-block:: console

   matflow go sample_texture_CTF_file.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for another submission. The output
table summarises structured values; inspect saved parameters and retained files
using :doc:`../user-guide/workflow-structure` when you need the full data.

Interpret and adapt
-------------------

Check that the selected phase exists in the input and that the plotted
orientation distribution has the intended specimen frame. Compare sampled
texture with the measurement before using it in a microstructure model.
Changing ``num_orientations`` changes the finite sample, not the source dataset.

Use :doc:`sample_texture_model_ODF` to compare a constructed distribution with a
measured one. Supplying a different phase or symmetry is a modelling change
and may require corresponding changes to the plotting task.

Template and source
-------------------

.. include:: _sources/sample_texture_CTF_file.rst.inc

.. literalinclude:: ../examples/sample_texture_CTF_file.yaml
   :language: yaml
