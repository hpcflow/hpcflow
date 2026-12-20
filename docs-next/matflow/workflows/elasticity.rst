Generate an elastic curve and recover its modulus
=================================================

**Theme:** :doc:`learning`. **Software:** Python and MatFlow; no external solver.
**Validation:** the base, paired and combined teaching cases have been exercised
through the CLI with isolated configuration and matching application versions.

Generate synthetic uniaxial stress-strain data from a prescribed Young's modulus,
then estimate the modulus from that data. Because the relationship is linear,
you can check the fitted result against the prescribed value.

Workflow diagram
----------------

.. workflow-diagram:: elasticity
   :alt: Task and element dependency diagram: The modulus-estimation element depends on the elastic-response element.
   :class: workflow-diagram

   The modulus-estimation element depends on the elastic-response element.

:download:`Open full-size SVG <_diagrams/elasticity.svg>` |
:download:`Resolved graph data <_diagrams/elasticity.json>`

Task sequence
-------------

1. :doc:`../tasks/elastic_response` creates equally spaced strain samples and
   calculates stress in MPa from a modulus given in GPa.
2. :doc:`../tasks/estimate_modulus` fits a least-squares line through the origin
   and converts its slope back to GPa.

The strain and stress lists are passed as complete parameter values between the
two tasks. Individual points are not separate workflow elements.

Run the bundled example
-----------------------

Complete the :ref:`quick setup <quick-setup>` with a MatFlow/SDK version containing the
bundled demo and output-table commands, then copy into a writable directory:

.. code-block:: console

   matflow demo-workflow copy elasticity .
   matflow go elasticity --name elasticity-gallery --wait
   matflow show -1 --outputs

Choose an unused workflow name when submitting again. Keep the template and its
two Python scripts together. You can also extract the
:download:`versioned bundle <../examples/elasticity.zip>`.

Interpret the outputs
---------------------

The base case uses 70 GPa and strain samples ``[0.0, 0.001, 0.002]``.
The resulting stresses are ``[0.0, 70.0, 140.0]`` MPa, and the fitted modulus
is approximately 70 GPa. Small floating-point differences are expected.

Recovering a prescribed modulus verifies this teaching calculation; it does not
validate a real material law or establish that experimental data are elastic.
The estimator fixes the intercept at zero, so interpreting measured data would
require an appropriate fitting range and treatment of offsets.

Compare material parameters
---------------------------

Change the first task's modulus or maximum strain and predict which outputs
should change. The :doc:`../user-guide/tutorials/parameter-study` compares 70
and 210 GPa at two strain ranges using the same scripts. See the individual task
pages for input types, units and example parameterisations.

Template
--------

.. literalinclude:: ../examples/elasticity/elasticity.yaml
   :language: yaml

Continue with :doc:`crystal-plasticity` for a spatially resolved mechanical
simulation, or :doc:`microstructure` to explore microstructure generation first.
