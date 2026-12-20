Generate a linear elastic response
==================================

**Schema:** ``elastic_response``

Generate equally spaced strains and their uniaxial stresses for a linear elastic material.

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

.. dropdown:: demo_youngs_modulus_gpa ? int | float

   **Type:** ``int | float``. **Required.**

   Prescribed Young's modulus in GPa; must be positive.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_youngs_modulus_gpa: 70

   .. code-block:: yaml

      demo_youngs_modulus_gpa: 210

.. dropdown:: demo_strain_max ? int | float

   **Type:** ``int | float``. **Required.**

   Maximum strain (dimensionless); must be positive.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_strain_max: 0.002

   .. code-block:: yaml

      demo_strain_max: 0.004

.. dropdown:: demo_count ? int

   **Type:** ``int``. **Required.**

   Number of equally spaced samples, including zero and maximum strain; integer of at least two.

   Example entries under the task's ``inputs:``:

   .. code-block:: yaml

      demo_count: 3

Outputs
-------

.. list-table::
   :header-rows: 1

   * - Parameter
     - Meaning
   * - ``demo_strain``
     - Strain samples (dimensionless).
   * - ``demo_stress_mpa``
     - Corresponding stress samples in MPa.

Stress is ``1000 * modulus_gpa * strain`` in MPa. This is a teaching
calculation with a prescribed linear constitutive law, without an external
solver. It does not model plasticity or establish an elastic limit.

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

70 GPa, small strain range
~~~~~~~~~~~~~~~~~~~~~~~~~~

.. literalinclude:: examples/elastic_response-1.yaml
   :language: yaml

.. code-block:: console

   matflow go elasticity --name elastic_response-example-1 --wait
   matflow show -1 --outputs

Expected ``demo_strain``: ``[0.0, 0.001, 0.002]``.

Expected ``demo_stress_mpa``: ``[0.0, 70.0, 140.0]``.

210 GPa, wider strain range
~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. literalinclude:: examples/elastic_response-2.yaml
   :language: yaml

.. code-block:: console

   matflow go elasticity --name elastic_response-example-2 --wait
   matflow show -1 --outputs

Expected ``demo_strain``: ``[0.0, 0.002, 0.004]``.

Expected ``demo_stress_mpa``: ``[0.0, 420.0, 840.0]``.

Schema definition
-----------------

.. literalinclude:: ../examples/elasticity/elasticity.yaml
   :language: yaml
   :start-at:     - objective: elastic_response
   :end-before:     - objective: estimate_modulus
   :dedent: 4

Calculation script
------------------

.. literalinclude:: ../examples/elasticity/elastic_response.py
   :language: python

See :doc:`../user-guide/features/tasks` for the task/schema model and
:doc:`../user-guide/tutorials/parameter-study` for a complete study linking
multiple schemas. Use :doc:`../user-guide/features/sequences` to run several
parameterisations in one submission.
