Crystal plasticity
==================

Use DAMASK to solve a heterogeneous crystal-plasticity loading problem and
extract quantities such as averaged stress and strain. These workflows need
solver and post-processing environments in addition to the MatFlow package.

Start with :doc:`learning` if you want a predictable local result before setting
up external software. Use :doc:`microstructure` to explore generation separately
before coupling it to a mechanical simulation.

.. toctree::
   :maxdepth: 1

   tension_DAMASK_Al

For calibration against experimental tensile data, see
:doc:`fit_single_crystal_parameters` under :doc:`calibration`.

For multi-load training campaigns, see :doc:`generate_ROM_training_data` under
:doc:`reduced-order-models`.

For repeated coarse- and fine-grid analyses in a sampling study, see
:doc:`subset_simulation_DAMASK_Mg_DA` under :doc:`uncertainty`.

Return to :doc:`index` to choose another theme.
