Fit a toy model with a Levenberg-Marquardt loop
===============================================

**Theme:** :doc:`calibration`. **Software:** Python and the dependencies of the fitting scripts.
**Validation:** the YAML and task selectors were checked against the recorded
source revision. This page does not report a verified execution.

Explore iterative parameter fitting with synthetic reference data before
introducing an expensive scientific model. Three unknown parameters start from
a deliberately different initial guess, and an optimisation loop updates them
using perturbed model evaluations.

Workflow diagram
----------------

.. workflow-diagram:: lm_fit_toy_model
   :alt: Reference-data generation and parameter perturbation feed four model-evaluation elements, followed by a grouped fitting update inside an optimisation loop.

   Initial element counts are 1, 1, 4 and 1. The fitting loop covers parameter
   perturbation, model evaluation and parameter updates; reference data are
   generated outside the loop.

:download:`Open full-size SVG <_diagrams/lm_fit_toy_model.svg>` |
:download:`Resolved graph data <_diagrams/lm_fit_toy_model.json>`

The four model-evaluation elements come from the ``inputs.index`` sequence
(zero through three). Their results feed the grouped fitting update. Reference
data also supply the model-evaluation task, so the dependencies are not simply
a linear chain of four tasks.

The loop stops when ``outputs.is_converged`` satisfies ``value.equal_to: true``,
with 100 configured iterations as its limit. Only the initial element space is
expanded; the return arrow shows the iterative control flow. The graph was
resolved without executing the model or fitting scripts.

Task sequence
-------------

1. ``get_reference_data_toy_model`` builds reference data from
   ``p_true: [2.5, -1.3, 0.5e9]``.
2. ``perturb_parameters`` starts from ``p_0: [1.0, -0.5, 1.0e9]`` and constructs
   parameter perturbations.
3. ``system_analysis_toy_model_2`` evaluates index values zero through three;
   the ``jac_approx`` group collects evaluations for the update.
4. ``lm_fit`` computes the next update and an ``is_converged`` result.

Prepare the example
-------------------

Configure the ``python`` selected by the fitting schemas and ensure the
script dependencies are installed. Verify the selected schemas are available in
your MatFlow version; base Python setup does not check every scientific import.

The ``lm_opt`` loop repeats the perturbation, model evaluation and fit tasks
up to 100 iterations, stopping on ``outputs.is_converged``. It uses named task
references and ``stop_tol: 1e-10``. Review loop membership if adding or replacing
tasks; ``combine_scripts: true`` also affects the execution artifacts.

Download the template below into a writable directory and configure the required
environments using :doc:`../install/environments/existing-software`. Review your local or cluster
resource settings before submission; see :doc:`../install/configuration/local-and-cluster`.

.. code-block:: console

   matflow go lm_fit_toy_model.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for another submission. The output
table summarises structured values; inspect saved parameters and retained files
using :doc:`../user-guide/workflow-structure` when you need the full data.

Interpret and adapt
-------------------

Inspect the estimated parameters, convergence flag and iteration history
rather than treating the iteration limit as success. The reference parameters
are known here, but no recovered values or convergence rate have been verified
for this documentation page. Parameter magnitudes span several orders, so
scaling and initial guesses matter when adapting the example.

First vary the initial guess while keeping the synthetic reference fixed. To
fit measured data later, define a compatible model/response interface and review
residual weighting and units; importing :doc:`read_tensile_test_CSV` alone does
not make this toy fitting workflow suitable for a material calibration.

Template and source
-------------------

.. include:: _sources/lm_fit_toy_model.rst.inc

.. literalinclude:: ../examples/lm_fit_toy_model.yaml
   :language: yaml
