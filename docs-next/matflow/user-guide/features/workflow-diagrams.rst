Workflow diagrams
=================

Load your own MatFlow workflow template, for example a tensile-loading study:

.. code-block:: python

   from matflow import app

   template = app.WorkflowTemplate.from_YAML_file("tension.yaml")

.. shared-include:: features/workflow-diagrams.rst.inc

From the command line
---------------------

.. code-block:: console

   python -m hpcflow.sdk.diagrams tension.yaml --app matflow -o tension.svg
   python -m hpcflow.sdk.diagrams path/to/workflow --app matflow --workflow -o tension.svg

Use ``--config-dir`` to select a MatFlow configuration directory and
``--presentation`` to read layout hints from JSON. The installed hpcflow version
must include the shared diagram generator. See :doc:`../../workflows/index` for
schematics of materials workflows.
