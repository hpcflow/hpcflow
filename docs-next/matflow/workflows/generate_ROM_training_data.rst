Generate training data for a reduced-order model
================================================

**Theme:** :doc:`reduced-order-models`, using :doc:`crystal-plasticity` simulations.
**Software:** Python MTEX, DREAM.3D, DAMASK and their preparation/parsing packages.
**Validation:** the initial element graph was resolved with the pinned schemas
for a small 3-load-case, 2-microstructure scenario. No scientific task was run.

Generate a campaign of crystal-plasticity responses for later reduced-order
model (ROM) training. The workflow samples load cases, EBSD-derived orientations,
microstructures and material-parameter rows, then saves stress and deformation
histories. It generates training data; it does not train or validate a ROM.

Workflow diagram
----------------

.. workflow-diagram:: generate_ROM_training_data
   :alt: One load-generation element supplies six DAMASK simulations. Six orientation samples feed six microstructure elements, which each supply a corresponding simulation.

   With 3 load cases and 2 microstructures per case, initial task-element counts
   are 1, 6, 6 and 6. The load-generation task produces three load-case outputs;
   they are not three separate elements in that task.

:download:`Open full-size SVG <_diagrams/generate_ROM_training_data.svg>` |
:download:`Resolved graph data <_diagrams/generate_ROM_training_data.json>`

The shared load-generation dependency uses one long trunk before branching to
the simulations. Each orientation/microstructure path remains distinct. Click
a task block to inspect its locally defined inputs; the statistical
microstructure task title links to its schema documentation.

The schematic uses six repeated rows of the template's fixed material values
as a **shape-only stand-in** for the posterior file. This preserves the number
of sampled rows and the sequence/nesting declarations for graph planning. These
rows are not posterior samples and are never used to run simulations. The real
posterior and EBSD data were not downloaded or read. The graph JSON records the
scenario and this planning assumption.

Task sequence and campaign size
-------------------------------

1. ``generate_load_cases_random_exponential`` creates the requested number of
   load-case values in a single task element. The template requests 500 load
   steps with one increment per step and volume conservation.
2. ``sample_texture_from_CTF_file_mtex_python`` samples 1200 orientations per
   element from an aluminium EBSD dataset, repeated once per intended simulation.
3. ``generate_volume_element_from_statistics`` uses each orientation sample and
   DREAM.3D phase/grain statistics to generate a volume element.
4. ``simulate_VE_loading_damask`` combines the load cases, microstructure paths
   and sampled material rows into the simulation campaign.

The selected scenario has six simulations. The template uses explicit nesting
orders to pair the six geometry/material rows with the intended load/repeat
combinations rather than taking every possible cross-product. When adapting
this design, inspect the resolved element counts before submitting; increasing
both counts multiplies solver work.

Inputs and software to prepare
------------------------------

* **Experimental texture:** supply ``texture_Al.ctf`` through your demo-data setup
  or replace ``CTF_file_path`` with an accessible measurement. Check phase labels,
  symmetry and reference-frame settings for that measurement.
* **Material samples:** supply ``posterior.txt`` or replace
  ``inputs.material_parameters``. The sampled table must contain enough rows and
  four columns in the order selected by ``multi_path_sequences``: ``a_sl``,
  ``xi_0_sl[0]``, ``xi_inf_sl[0]`` and ``h_0_sl-sl``. Check units and provenance;
  the schematic's stand-in rows are not a dataset for use here.
* **Software environments:** configure ``python`` for the Python MTEX sampling
  script, ``dream_3D`` for microstructure generation, and the DAMASK solver
  and Python processing environments. This sampling task uses Python MTEX,
  rather than the MATLAB MTEX task used by some other gallery examples.
* **Microstructure:** review ``grid_size``, physical size, grain statistics and
  direct orientation assignment. The 1200 sampled orientations must be sufficient
  for first-phase grains in the generated geometry. See
  :doc:`../tasks/generate_volume_element_from_statistics` for that distinction.

Follow :doc:`../install/environments/existing-software` for software registration. The source
snapshot also includes site-specific Slurm partition, node-exclusion and
``--stepmgr`` settings. Adapt or remove them for your machine, and review
``max_array_size``, time requests and solver core counts with your scheduler.
These settings are not a portable cluster configuration.

Run a reviewed copy
-------------------

Download the YAML, provide real input data and adapt the resource settings before
submitting. Use a small campaign first:

.. code-block:: console

   matflow go generate_ROM_training_data.yaml --var num_load_cases 3 --var num_microstructures_per_load_case 2 --wait
   matflow show -1 -f
   matflow show -1 --outputs

Choose an unused workflow name with ``--name`` for another submission. The
variable values above match the schematic; the export itself does not submit
these commands or establish that the external software is configured correctly.

Outputs and dataset checks
--------------------------

The template requests phase-averaged Cauchy stress and deformation-gradient
histories under ``VE_response.phase_data.vol_avg_stress`` and
``VE_response.phase_data.vol_avg_def_grad``. The CLI table summarises structured
outputs; use :doc:`../user-guide/workflow-structure` to locate complete data and
execution artifacts.

Keep load cases, sampled material rows, microstructure identities and time
increments associated with each response. Check successful completion, output
lengths and numerical quality before treating the campaign as a training set.
Separating training and validation cases, fitting a reduced-order model and
assessing predictive error are subsequent modelling steps.

Template and source
-------------------

.. include:: _sources/generate_ROM_training_data.rst.inc

.. literalinclude:: ../examples/generate_ROM_training_data.yaml
   :language: yaml
