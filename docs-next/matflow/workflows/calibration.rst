Calibration and fitting
=======================

Start with a synthetic model whose reference parameters are known, then study
the optimisation loop, response interface and convergence behaviour before
connecting a material simulation or measured data. Continue with
:doc:`fit_single_crystal_parameters` to combine DAMASK responses and an
experimental tensile curve in a material-parameter fit.

.. toctree::
   :maxdepth: 1

   lm_fit_toy_model
   fit_single_crystal_parameters

See :doc:`experimental-data` for a separate data-import example. A fitting loop
needs a compatible model and residual definition; the gallery examples are not
automatically interchangeable stages. Return to :doc:`index` for other themes.
