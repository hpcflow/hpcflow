Magnesium subset simulation with DAMASK and delayed acceptance
==============================================================

**Theme:** :doc:`uncertainty`, with :doc:`crystal-plasticity` analyses.
**Software:** DAMASK and the MatFlow environments for volume-element generation,
statistical sampling and yield-stress post-processing.
**Validation:** the schematic was resolved from the pinned template and task
definitions; no DAMASK simulations were executed and no failure probability is
asserted here.

This advanced example combines subset simulation with coarse- and fine-grid
crystal-plasticity analyses of magnesium. Start with
:doc:`subset_simulation_toy_model` to inspect the sampling structure, and
:doc:`tension_DAMASK_Al` to understand the mechanical-analysis stages separately.

Workflow diagram
----------------

.. workflow-diagram:: subset_simulation_DAMASK_Mg_DA
   :alt: Nineteen expanded task rows for magnesium subset simulation: initial fine-grid analyses, coarse-grid sub-chains, fine-grid corrections and three nested loops.

   Eleven template tasks expand to nineteen rows. The initial sample and fine-grid
   analysis each have 100 elements; threshold collation has one; the remaining
   rows have ten. Large rows and their connections are abbreviated.

:download:`Open full-size SVG <_diagrams/subset_simulation_DAMASK_Mg_DA.svg>` |
:download:`Resolved graph data <_diagrams/subset_simulation_DAMASK_Mg_DA.json>`

The two ``system_analysis`` meta-task definitions each contain three tasks:
generate a volume element, simulate loading with DAMASK, and evaluate a
yield-stress limit state. The schematic expands every occurrence so that the
actual element dependencies are visible. Its row numbers therefore differ
from the eleven top-level entries in the YAML.

.. list-table:: Analysis blocks in the expanded schematic
   :header-rows: 1
   :widths: 22 23 20 35

   * - Diagram rows
     - Grid
     - Initial elements
     - Purpose
   * - 2–4
     - ``32 × 32 × 32``
     - 100
     - Evaluate the initial samples with the fine model.
   * - 7–9
     - ``16 × 16 × 16``
     - 10
     - Initialise the coarse-model chain evaluations.
   * - 11–13
     - ``16 × 16 × 16``
     - 10
     - Evaluate proposals within the coarse sub-chain.
   * - 16–18
     - ``32 × 32 × 32``
     - 10
     - Evaluate the selected states with the fine model.

The template uses 120-dimensional states, 100 initial samples, ten chain
indices and ``p_0: 0.1``. Both analysis definitions use magnesium and a
yield-stress threshold of 55 MPa. These are example settings, not validated
material calibration or numerical-convergence results.

Nested loops
------------

The **Coarse sub-chain** loop covers rows 10–14 and has three configured
iterations. **Markov chain states** covers rows 10–19 with nine configured
iterations. **Subset levels** covers rows 5–19 with four configured iterations;
its termination condition is checked at row 5 and stops when
``outputs.is_finished`` equals ``true``.

Dashed arrows show these configured returns. They do not expand runtime
acceptance decisions, failures or later iterations. The graph download retains
all resolved initial element dependencies; the drawing omits redundant links.
Click a task's details to inspect the inputs defined for that expanded task.

Generate the diagram yourself
-----------------------------

With the updated hpcflow SDK installed, the notebook example is:

.. code-block:: python

   from pathlib import Path
   import matflow as mf
   from hpcflow.sdk.diagrams import render_template

   template = mf.load_demo_workflow("subset_simulation_DAMASK_Mg_DA")
   Path("SuS-DA.svg").write_text(render_template(template), encoding="utf-8")

This plans the workflow in a temporary store without running DAMASK or
submitting jobs. Installed releases may contain a different demo revision.
To preview the pinned download from this page instead, use:

.. code-block:: console

   python -m hpcflow.sdk.diagrams subset_simulation_DAMASK_Mg_DA.yaml --app matflow -o SuS-DA.svg

See :doc:`../user-guide/features/workflow-diagrams` for the programmatic API and
layout overrides. Before executing this workflow, configure the required
software environments and review the cluster-specific resources, scheduler
directives, material parameters, grid sizes and sampling choices in the template.

Template and source
-------------------

.. include:: _sources/subset_simulation_DAMASK_Mg_DA.rst.inc

.. literalinclude:: ../examples/subset_simulation_DAMASK_Mg_DA.yaml
   :language: yaml
