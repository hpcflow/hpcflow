Load an aluminium volume element with DAMASK
============================================

**Theme:** :doc:`crystal-plasticity`. **Software:** DAMASK and its Python
pre-/post-processing dependencies.
**Validation:** repository snapshot; this page does not report a verified solver run.

Connect random microstructure generation to a uniaxial crystal-plasticity
simulation and extract averaged stress and strain. Unlike the Python-only
:doc:`elasticity` model, this workflow resolves a heterogeneous voxelised
microstructure and uses an aluminium constitutive parameter set.

Workflow diagram
----------------

.. workflow-diagram:: tension_DAMASK_Al
   :alt: Three connected tasks: generate microstructure seeds, generate a volume element, and simulate uniaxial loading.

   One element per task: seed generation, Voronoi geometry, then DAMASK loading.

:download:`Open full-size SVG <_diagrams/tension_DAMASK_Al.svg>` |
:download:`Resolved graph data <_diagrams/tension_DAMASK_Al.json>`

The connections are resolved from the pinned task definitions without running
DAMASK. The 200 loading increments in the template belong to the solver's
internal time stepping; they are not 200 workflow elements. Click a task block
to inspect its locally defined inputs. The volume-element task title links to its schema guide; the
other two dedicated schema pages have not yet been added to this preview.

Task sequence
-------------

1. ``generate_microstructure_seeds_from_random`` creates four seeds in a unit
   cube, labelled as aluminium.
2. ``generate_volume_element_from_voronoi`` constructs an 8 by 8 by 8 voxel grid.
3. ``simulate_VE_loading_damask`` applies loading, runs DAMASK and requests
   post-processing, response extraction and visualisation.

The mechanical task consumes the generated volume element. Its material model
includes cubic elasticity and phenomenological power-law slip; the numerical
values in the template are example inputs, not a calibration for an arbitrary
aluminium specimen.

Prepare the software and model
------------------------------

Configure the solver environment and Python environments required by all three
schemas. The preparation and parsing stages need DAMASK-related Python tooling
as well as the solver executable. Confirm compatibility between the installed
MatFlow schemas, DAMASK input format and available executable version. See
:doc:`../install/environments/existing-software` and :doc:`../install/configuration/local-and-cluster`.

Review these inputs before submission:

* **Microstructure:** grain count, domain size and ``VE_grid_size``. Four grains
  on an 8-cubed grid make a small demonstration, not a representative volume.
* **Loading:** x-direction uniaxial loading, total time, 200 increments and the
  prescribed deformation-gradient rate. Keep these consistent with your study.
* **Material:** phase labels, homogenisation label, elastic constants and slip
  parameters must describe the intended model and use consistent units.
* **Storage:** the example requests field data, grain data, visualisation and
  frequent output. Adjust output settings deliberately when increasing the grid
  or number of increments.

Run a reviewed copy
-------------------

Download and adapt the template below, then submit it with appropriate resources:

.. code-block:: console

   matflow go tension_DAMASK_Al.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for additional submissions. Inspect
solver logs as well as workflow status; :doc:`../user-guide/workflow-structure`
explains where submission artifacts and retained files live.

Read the requested outputs
--------------------------

The template requests volume-averaged equivalent stress, total strain and
plastic strain, alongside phase/orientation field data and selected grain data.
It also requests post-processing of Cauchy stress, strains and IPF colours,
visualisation at selected increments and a yield-stress calculation.

Check which quantities the installed schema actually saved before interpreting
them. No reference stress-strain curve or yield value is asserted here. A useful
next study keeps the material and loading fixed while varying microstructure or
grid resolution; keep numerical-convergence checks separate from material fitting.

Use :doc:`../tasks/generate_volume_element_from_voronoi` to inspect generation
independently, or :doc:`microstructure` for alternative generation methods.

Template and source
-------------------

.. include:: _sources/tension_DAMASK_Al.rst.inc

.. literalinclude:: ../examples/tension_DAMASK_Al.yaml
   :language: yaml
