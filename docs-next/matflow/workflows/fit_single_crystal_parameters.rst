Fit crystal-plasticity parameters to a tensile test
===================================================

**Theme:** :doc:`calibration`, with :doc:`crystal-plasticity` simulations.
**Software:** DAMASK, its Python preparation/post-processing tools, and Formable.
**Validation:** the schematic was resolved from the pinned workflow and task
definitions. No fitting scripts or DAMASK simulations were executed for this page.

Fit three single-crystal plasticity parameters by comparing a simulated uniaxial
response with experimental tensile data. The workflow prepares one volume
element and reads one measurement, then repeats a group of simulations and a
Levenberg-Marquardt update. Start with :doc:`lm_fit_toy_model` to understand the
fitting pattern before configuring the scientific software.

Workflow diagram
----------------

.. workflow-diagram:: fit_single_crystal_parameters
   :alt: Seed generation and a volume element feed four DAMASK simulations. A separate tensile-data input joins their responses at a fitting update. Simulation and updating form a convergence-controlled loop.

   Initial element counts are 1, 1, 1, 4 and 1. Geometry and measurement inputs
   stay outside the fitting loop; the four simulations feed one grouped update.

:download:`Open full-size SVG <_diagrams/fit_single_crystal_parameters.svg>` |
:download:`Resolved graph data <_diagrams/fit_single_crystal_parameters.json>`

The shared geometry connection uses one trunk, branching near the four
simulations. Click a task block to inspect its locally defined inputs.
The experimental-data branch connects directly to fitting, rather than to the
geometry or mechanical solver. Each fitting iteration has one baseline
simulation and three perturbed cases. These are workflow elements; the loading
increments inside each DAMASK solve are not additional elements in this diagram.
The loop return is symbolic: subsequent trial values and convergence outcomes
are determined when the workflow runs.

Tasks and data
--------------

1. ``generate_microstructure_seeds_from_random`` generates 2000 aluminium seed
   positions in a unit-cube domain. The seed count is not a workflow repeat count.
2. ``generate_volume_element_from_voronoi`` constructs a 32 by 32 by 32 voxelised
   geometry. See :doc:`../tasks/generate_volume_element_from_voronoi` for the
   generation method and its input types.
3. ``read_tensile_test_from_CSV`` reads the experimental engineering stress and
   strain data. The :doc:`read_tensile_test_CSV` example explains file parsing.
4. ``simulate_VE_loading_damask`` runs the baseline and three parameter
   perturbations under the same x-direction uniaxial loading. The template
   requests 170 increments and averaged stress/strain tensor outputs.
5. ``fit_single_crystal_parameters`` consumes the grouped simulation responses,
   parameter cases and tensile data, evaluates the trial, and proposes another
   parameter set.

Parameters being fitted
-----------------------

The example fixes the elastic constants and the other constitutive settings,
and varies these aluminium slip parameters. Stress-like values in the YAML
use Pa; the table below uses MPa for readability.

.. list-table::
   :header-rows: 1

   * - Parameter
     - Initial value (MPa)
     - Bounds (MPa)
   * - ``h_0_sl-sl``
     - 400
     - 100 to 1000
   * - ``xi_0_sl[0]``
     - 30
     - 10 to 100
   * - ``xi_inf_sl[0]``
     - 95
     - 50 to 300

The sequence contains a null perturbation for the baseline and one
``multiplicative: 1.05`` request for each parameter. A 5% increase can be clipped
or reversed to respect its bounds. Keep the baseline case when adapting the
sequence: the fitting script needs it to assess the simulated trial.

Requirements and input data
---------------------------

Configure the DAMASK solver environment, ``damask_parse`` for preparation
and parsing, and ``formable`` for CSV import and fitting. Use compatible
MatFlow, Formable and DAMASK versions containing the task behaviour recorded in
the source snapshot; older releases may differ. Follow
:doc:`../install/environments/existing-software` and :doc:`../install/configuration/local-and-cluster` to describe
software paths and execution resources.

The YAML references ``<<demo_data_file:surfalex_tensile_test.csv>>``. Obtain the
matching demo data through your installation, or replace ``CSV_file_path`` with
your own accessible file. The YAML download does not contain the measurement.
The schematic exporter substitutes only a symbolic file path; it does not
download or read experimental data.

Review the CSV delimiter, header settings and zero-based column indices. This
example reads engineering strain from column zero and engineering stress from
column one, declaring stress in MPa. Check strain conventions, units and the
selected data range before fitting your own measurements.

Run a reviewed copy
-------------------

Download the template, check the measurement and configured software, and review
the grid, loading and output settings before submitting. Four DAMASK solves per
iteration make this substantially more expensive than the toy fitting example.

.. code-block:: console

   matflow go fit_single_crystal_parameters.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for another submission. Locate
solver logs, saved parameters and output files using
:doc:`../user-guide/workflow-structure`. Inspect the fit diagnostics as well as
task completion status.

Convergence and interpreting the result
---------------------------------------

The loop stops when ``outputs.is_converged`` is true, or reaches seven configured
iterations. In this snapshot, convergence means the best accepted simulation's
measured mean absolute stress error is at most ``fitting_error_tolerance``:
``2.0e6`` Pa, or 2 MPa. Reaching the iteration limit does not imply convergence.

Distinguish the outputs when selecting a result:

* ``best_single_crystal_parameters`` contains the best measured parameter set.
* ``single_crystal_parameters`` is the next proposed trial; the final proposal
  has not necessarily been simulated.
* ``fitting_history`` records trial acceptance, measured errors, best parameters,
  the next proposal and damping for each simulated iteration.
* ``is_converged`` reports whether the measured-error criterion was met;
  ``levenberg_marquardt_fitter`` preserves the fitting state.

Inspect the best simulated curve, residuals and accepted history before using
the fitted values. Fitting one macroscopic curve does not by itself establish
parameter uniqueness, transferability to another loading path, or adequate
microstructure/grid resolution. Keep those checks distinct from the numerical
convergence flag.

Template and source
-------------------

.. include:: _sources/fit_single_crystal_parameters.rst.inc

.. literalinclude:: ../examples/fit_single_crystal_parameters.yaml
   :language: yaml
