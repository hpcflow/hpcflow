Simulate grain growth from a random Voronoi state
=================================================

**Theme:** :doc:`phase-field`. **Software:** CIPHER and its Python preparation/post-processing packages.
**Validation:** the YAML and task selectors were checked against the recorded
source revision. This page does not report a verified execution.

Generate a two-dimensional random Voronoi phase-field input and evolve it with
CIPHER. This expands the gallery from static geometry generation to
microstructure evolution.

Task sequence
-------------

1. ``generate_phase_field_input_from_random_voronoi`` creates the input state
   on a 128 by 128 grid, with two phases and one aluminium material definition.
2. ``simulate_grain_growth`` runs CIPHER, derives ``num_voxels_per_phase`` and
   requests selected saved fields and time samples.

Prepare the example
-------------------

Configure ``cipher_processing`` for input generation and output parsing,
and ``cipher`` with the ``cipher`` executable for simulation. Check
compatibility with the CIPHER input format used by your installed schemas.

Review ``materials``, ``interfaces`` and ``solution_parameters`` together:
interface energy/mobility, diffuse-interface width, temperature, adaptive mesh
settings, tolerances and end time all affect the calculation. The two phase
identifiers do not imply two distinct material definitions: this example lists
one material, ``Al``. Keep numerical and physical unit conventions consistent.

The seed under ``solution_parameters`` is a solver setting. It is distinct from
the input-generation schema's optional ``random_seed``; it does not by itself
establish reproducibility of every random preparation step.

Download the template below into a writable directory and configure the required
environments using :doc:`../install/environments/existing-software`. Review your local or cluster
resource settings before submission; see :doc:`../install/configuration/local-and-cluster`.

.. code-block:: console

   matflow go grain_growth_random_voronoi.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for another submission. The output
table summarises structured values; inspect saved parameters and retained files
using :doc:`../user-guide/workflow-structure` when you need the full data.

Interpret and adapt
-------------------

Inspect phase/material maps and the saved voxel counts over time. The template
requests different save schedules for different fields; compare actual sample
times rather than assuming all output arrays share a time axis.

Start with a small, reviewed case before increasing grid resolution or time.
An apparent morphology change should be assessed alongside interface resolution,
mesh adaptation and time integration. This page does not assert a growth law or
reference kinetic result. Use :doc:`microstructure` for static generation and
:doc:`crystal-plasticity` for mechanical loading workflows.

Template and source
-------------------

.. include:: _sources/grain_growth_random_voronoi.rst.inc

.. literalinclude:: ../examples/grain_growth_random_voronoi.yaml
   :language: yaml
