Explore subset simulation with a toy model
==========================================

**Theme:** :doc:`uncertainty`. **Software:** the Python environment required by
the subset-simulation schemas, including their statistical dependencies.
**Validation:** repository snapshot; no probability estimate is asserted for this page.

Study the sampling and control-flow structure of subset simulation before
replacing the toy analysis with a costly scientific solver. The template uses
a 200-dimensional toy system, an initial set of 100 samples and a target failure
probability input of ``1e-4``. That target is a model setting, not a verified
workflow result or accuracy guarantee.

For the DAMASK version with coarse- and fine-grid analyses and nested delayed
acceptance, see :doc:`subset_simulation_DAMASK_Mg_DA`.

Workflow diagram
----------------

.. workflow-diagram:: subset_simulation_toy_model
   :alt: Task and element dependency diagram: Initial element counts are 100, 100, 1, 10, 10, 10 and 10. Large rows and their connections are abbreviated; loop bands show configured iteration regions.
   :class: workflow-diagram

   Initial element counts are 100, 100, 1, 10, 10, 10 and 10. Large rows and their connections are abbreviated; loop bands show configured iteration regions.

:download:`Open full-size SVG <_diagrams/subset_simulation_toy_model.svg>` |
:download:`Resolved graph data <_diagrams/subset_simulation_toy_model.json>`

The graph is resolved by the hpcflow SDK using the pinned task schemas. Only
initial-iteration element dependencies are considered. Direct links already
represented by an indirect element path are omitted from the schematic; the
downloadable graph data retains the complete dependencies. Dashed loop arrows represent
control flow, not extra parameter connections. Later iterations, convergence
and runtime state selection are not expanded. Display numbers are one-based;
element numbers appear inside their markers and are local to each task.

The outer loop's "Stop when finished" label corresponds to
``outputs.is_finished`` satisfying ``value.equal_to: true``. The exact condition
also appears in the loop arrow's SVG tooltip and the downloadable graph data.
Friendly display labels are annotations; the schema names remain below them.

Sampling stages
---------------

1. ``sample_direct_MC`` produces the initial samples using repeats.
2. ``system_analysis_toy_model`` evaluates those samples.
3. ``collate_results`` combines grouped results and determines level information.
4. ``initialise_markov_chains`` sets up ten chains.
5. ``generate_next_state``, a second toy-model analysis and ``increment_chain``
   advance the chains inside the inner loop.

The ``markov_chain_state`` loop covers tasks 4, 5 and 6 with nine iterations.
The ``levels`` loop covers tasks 2 through 6, with a maximum of seven iterations
and a termination condition on task 2's ``outputs.is_finished``.
These task references are zero-based indices: inserting or reordering tasks
requires reviewing the loop definitions.

Requirements and scope
----------------------

Inspect the environments and executable labels selected by the installed task
schemas. The loop/grouping logic is part of hpcflow; the toy system and statistical
calculations are defined by MatFlow schemas. External mechanical software is not
a task in this template, but a Python environment with only MatFlow's base
installation may not contain every required scientific dependency.

Read :doc:`../user-guide/features/groups`, :doc:`../user-guide/features/loops`
and :doc:`../user-guide/features/sequences` before editing. The workflow sets
``combine_scripts: true``; review generated execution artifacts if diagnosing
where a chain or level failed.

Run and inspect
---------------

Download and review the template and selected environments, then submit:

.. code-block:: console

   matflow go subset_simulation_toy_model.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Inspect task, element and iteration identifiers together. Grouped results and
chain histories are structured outputs; the scalar output table is an entry
point rather than a complete statistical analysis. Locate execution logs and
saved parameters using :doc:`../user-guide/workflow-structure`.

Adapt carefully
---------------

The initial sample count, retained fraction ``p_0: 0.1``, chain count and chain
length are related choices. Changing just one can alter the sampling design.
Keep sample dimensions consistent across both analysis tasks, and review group
membership whenever the data flow changes. Estimate variability over independent
runs rather than treating a single result as an uncertainty assessment.

To replace the toy analysis, first define a task schema with compatible inputs
and outputs and test it independently. Then preserve the interface expected by
the sampling and collation tasks; see :doc:`../user-guide/workflow-design`.

Template and source
-------------------

.. include:: _sources/subset_simulation_toy_model.rst.inc

.. literalinclude:: ../examples/subset_simulation_toy_model.yaml
   :language: yaml
