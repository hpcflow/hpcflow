Estimate Young's modulus
========================

**Schema:** ``estimate_modulus``

Fit a least-squares straight line through the origin to stress-strain samples.

Availability and execution
--------------------------

This schema is defined in the copied teaching demo's ``template_components``;
it is not a globally registered built-in schema. Keep that definition and the
supporting scripts when reusing the examples. It uses ``python`` and the
``python_script`` executable. Complete the :ref:`quick setup <quick-setup>` first.

Inputs
------

Types below describe the calculation script's expected YAML inputs; the teaching
parameter definitions do not declare formal type-validation rules. Each input is
required unless it is connected from an upstream task.

.. dropdown:: demo_strain ? list[int | float]

   **Type:** ``list[int | float]``. **Required.**

   Dimensionless strain samples, with at least one nonzero value.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_strain:
      - 0.0
      - 0.001
      - 0.002

   .. code-block:: yaml

      demo_strain:
      - 0.0
      - 0.002
      - 0.004

.. dropdown:: demo_stress_mpa ? list[int | float]

   **Type:** ``list[int | float]``. **Required.**

   Stress samples in MPa, with the same length as the strain list.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_stress_mpa:
      - 0.0
      - 70.0
      - 140.0

   .. code-block:: yaml

      demo_stress_mpa:
      - 0.0
      - 420.0
      - 840.0

Outputs
-------

.. list-table::
   :header-rows: 1

   * - Parameter
     - Meaning
   * - ``demo_fitted_modulus_gpa``
     - Fitted slope, converted from MPa to GPa.

The fit is constrained to pass through zero: it does not estimate an intercept.
The script checks matching list lengths and a nonzero sum of squared strains.
Use strain as a fraction, not percent, and stress in MPa. Fitting synthetic
linear data recovers its prescribed modulus; real measurements require a
scientifically appropriate choice of fitting range and treatment of offsets.

Example parameterisations
-------------------------

Copy a fresh demo into an empty working directory:

.. code-block:: console

   matflow demo-workflow copy elasticity .

For each example below, replace the **entire** ``tasks:`` section at the end of
``elasticity/elasticity.yaml`` with the displayed block. Keep ``template_components``,
resources and scripts unchanged. Each block runs this schema as a single task,
with explicit inputs so it can be explored independently of the other demo tasks.
The blocks are task selections, not complete standalone workflow templates.
Choose an unused workflow name if repeating an example.

70 GPa response
~~~~~~~~~~~~~~~

.. literalinclude:: examples/estimate_modulus-1.yaml
   :language: yaml

.. code-block:: console

   matflow go elasticity --name estimate_modulus-example-1 --wait
   matflow show -1 --outputs

Expected ``demo_fitted_modulus_gpa``: ``70``.

210 GPa response
~~~~~~~~~~~~~~~~

.. literalinclude:: examples/estimate_modulus-2.yaml
   :language: yaml

.. code-block:: console

   matflow go elasticity --name estimate_modulus-example-2 --wait
   matflow show -1 --outputs

Expected ``demo_fitted_modulus_gpa``: ``210``.

Schema definition
-----------------

.. literalinclude:: ../examples/elasticity/elasticity.yaml
   :language: yaml
   :start-at:     - objective: estimate_modulus
   :end-before: tasks:
   :dedent: 4

Calculation script
------------------

.. literalinclude:: ../examples/elasticity/estimate_modulus.py
   :language: python

See :doc:`../user-guide/features/tasks` for the task/schema model and
:doc:`../user-guide/tutorials/parameter-study` for a complete study linking
multiple schemas. Use :doc:`../user-guide/features/sequences` to run several
parameterisations in one submission.
