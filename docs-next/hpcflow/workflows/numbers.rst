Generate, square and summarise numbers
======================================

**Theme:** :doc:`local-workflows`. **Software:** Python and hpcflow.
**Validation:** the documented base, paired and combined cases have been
exercised through the CLI with isolated configuration.

Use this example when you want a small calculation whose results you can work
out by hand. It demonstrates connected tasks and saved parameters without
requiring domain software or additional workflow-launcher code.

Workflow diagram
----------------

.. workflow-diagram:: numbers
   :alt: Task and element dependency diagram: Three tasks with one element each. Arrows show resolved element dependencies.
   :class: workflow-diagram

   Three tasks with one element each. Arrows show resolved element dependencies.

:download:`Open full-size SVG <_diagrams/numbers.svg>` |
:download:`Resolved graph data <_diagrams/numbers.json>`

How the workflow fits together
------------------------------

1. ``generate_numbers`` produces an arithmetic sequence from start, step and count.
2. ``square_numbers`` squares each entry in that list.
3. ``summarise_numbers`` calculates the arithmetic mean of the squared list.

A list is one parameter value, so three numbers do not mean three workflow
elements. Each task has one element in the base example. Browse the corresponding
schemas under :doc:`../tasks/index` for types and alternative parameterisations.

Run the bundled example
-----------------------

After :doc:`../install/configuration/python`, copy the demo into a writable directory:

.. code-block:: console

   hpcflow demo-workflow copy numbers .
   hpcflow go numbers --name numbers-gallery --wait
   hpcflow show -1 --outputs

Use an unused workflow name when repeating a submission. The copied directory
contains the named YAML template and its three calculation scripts; keep them
together when moving or adapting the example.

Inspect the result
------------------

The default inputs generate ``[0, 1, 2]`` and their squares ``[0, 1, 4]``.
The mean square is 5/3, displayed as about ``1.66666666667``. Read the task and
element columns in the output table to connect each value to its producer.

Change the calculation
----------------------

Change the first task's start, step or count while preserving the downstream
tasks. Predict the new list and its mean square before submitting another run.
Use :doc:`parameter-sweeps` to compare several input choices in one workflow.
The :doc:`../user-guide/adapt-demo` exercise demonstrates one scalar change.

Template and scripts
--------------------

:download:`Download the versioned bundle <../examples/numbers.zip>`.
This is the same teaching snapshot used by the task pages; it includes the
supporting scripts inside ``numbers/`` and needs no separate runner.

.. literalinclude:: ../examples/numbers/numbers.yaml
   :language: yaml

See :doc:`../user-guide/workflow-structure` to locate saved templates and results.
