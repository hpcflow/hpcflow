Compare paired cases and all combinations
=========================================

**Theme:** :doc:`parameter-studies`. **Software:** Python and hpcflow.
**Validation:** the paired and combined cases below have been checked through
the CLI against their expected saved outputs.

Use this workflow pattern when the same calculation must run for several
parameter choices. It reuses the :doc:`numbers` demo and its scripts: only the
first task's input selection changes.

Workflow diagrams
-----------------

The same three tasks have two elements each for paired cases and four each for
all combinations. Every connection below comes from a resolved input dependency.

.. workflow-diagram:: numbers-paired
   :alt: Task and element dependency diagram: Paired inputs: two connected cases through all three tasks.
   :class: workflow-diagram

   Paired inputs: two connected cases through all three tasks.

:download:`Open full-size SVG <_diagrams/numbers-paired.svg>` |
:download:`Resolved graph data <_diagrams/numbers-paired.json>`

.. workflow-diagram:: numbers-combined
   :alt: Task and element dependency diagram: Independent input combinations: four connected cases through all three tasks.
   :class: workflow-diagram

   Independent input combinations: four connected cases through all three tasks.

:download:`Open full-size SVG <_diagrams/numbers-combined.svg>` |
:download:`Resolved graph data <_diagrams/numbers-combined.json>`

Choose the sampling design
--------------------------

* **Paired cases:** use start values ``[0, 10]`` and steps ``[1, 2]`` together,
  producing the pairs (0, 1) and (10, 2).
* **All combinations:** use the same values independently, producing four pairs.

Both designs keep three numbers in each generated list. The number of list
entries is independent of the number of workflow elements.

Prepare the template
--------------------

Copy a fresh bundle into an empty working directory after completing
:doc:`../install/configuration/python`:

.. code-block:: console

   hpcflow demo-workflow copy numbers .

For paired cases, replace the entire first item under ``tasks:`` in
``numbers/numbers.yaml`` with this block; keep the other tasks and scripts:

.. literalinclude:: ../examples/numbers/paired.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name numbers-gallery-paired --wait
   hpcflow show -1 --outputs

For all combinations, replace that same first task with:

.. literalinclude:: ../examples/numbers/combined.yaml
   :language: yaml

.. code-block:: console

   hpcflow go numbers --name numbers-gallery-combined --wait
   hpcflow show -1 --outputs

Compare saved outputs
---------------------

.. list-table::
   :header-rows: 1

   * - Start
     - Step
     - Generated list
     - Mean square
     - Included in paired design?
   * - 0
     - 1
     - [0, 1, 2]
     - 5/3
     - Yes
   * - 0
     - 2
     - [0, 2, 4]
     - 20/3
     - No
   * - 10
     - 1
     - [10, 11, 12]
     - 365/3
     - No
   * - 10
     - 2
     - [10, 12, 14]
     - 440/3
     - Yes

There are two elements per task for paired cases and four for all combinations.
Use the element identifiers to track the generated lists through squaring and
averaging. A larger input product multiplies the work in each downstream task.

Adapt the pattern
-----------------

Choose paired sequences when the input values describe related cases; choose
independent nesting orders when you intend a full combination study. See
:doc:`../user-guide/features/sequences` for the mechanics, or
:doc:`../user-guide/tutorials/parameter-study` for a guided version.
The snippets are first-task replacements, not standalone workflow templates;
:doc:`numbers` provides the complete bundle.
