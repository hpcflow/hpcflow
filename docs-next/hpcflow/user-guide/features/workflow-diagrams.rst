Workflow diagrams
=================

Load your own hpcflow workflow template:

.. code-block:: python

   from hpcflow.app import app

   template = app.WorkflowTemplate.from_YAML_file("workflow.yaml")

.. shared-include:: features/workflow-diagrams.rst.inc

From the command line
---------------------

.. code-block:: console

   python -m hpcflow.sdk.diagrams workflow.yaml -o workflow.svg
   python -m hpcflow.sdk.diagrams path/to/workflow --workflow -o workflow.svg

Use ``--config-dir`` to select a configuration directory and ``--presentation``
to read layout hints from a JSON file. See :doc:`../../workflows/index` for
schematics of complete examples.
