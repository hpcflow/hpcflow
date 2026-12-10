Run a minimal shell task
========================

**Theme:** :doc:`local-workflows`. **Software:** hpcflow and a supported local shell.
**Validation:** repository snapshot; execution has not been rechecked for this page.

Inspect the smallest gallery template: a single built-in test schema with one
input. The ``test_t1_conditional_OS`` schema chooses a Bash or PowerShell action
according to the operating system. It adds 100 to ``p1`` and captures the result
as ``p2``; the snapshot's ``p1: 101`` therefore gives an expected ``p2`` of 201.

This is useful for understanding basic submission with a built-in schema. Use
:doc:`numbers` for a self-contained multi-task calculation that you can adapt
without depending on a test-schema name.

Workflow diagram
----------------

.. workflow-diagram:: workflow_1
   :alt: Task and element dependency diagram: One task, one element, and no upstream task dependencies.
   :class: workflow-diagram

   One task, one element, and no upstream task dependencies.

:download:`Open full-size SVG <_diagrams/workflow_1.svg>` |
:download:`Resolved graph data <_diagrams/workflow_1.json>`

Run and inspect
---------------

After installing and configuring hpcflow, download the template below into a
writable working directory. Check its selected schema exists in your installed
version before submission:

.. code-block:: console

   hpcflow go workflow_1.yaml --name shell-gallery --wait
   hpcflow show -1 --outputs
   hpcflow show -1 -f

The output table should identify the saved ``p2`` value. If it is unset, inspect
task status and the generated jobscript's output/error files. See
:doc:`../user-guide/workflow-structure` for their locations.

What to change
--------------

Change ``p1`` and predict ``p2`` by adding 100. Keep the original template for
comparison and submit another copy with an unused workflow name. This example
has one task and one element; it does not demonstrate data propagation or
parallel execution. Continue with :doc:`numbers` for connected tasks, or
:doc:`parameter-sweeps` for multiple cases.

Template and source
-------------------

.. include:: _sources/workflow_1.rst.inc

.. literalinclude:: ../examples/workflow_1.yaml
   :language: yaml
