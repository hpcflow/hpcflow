Sample a random texture with MTEX
=================================

**Schema:** ``sample_texture_random_mtex``
(objective ``sample_texture``, method ``random``, implementation ``mtex``).

Generate a sample of crystal orientations from a random texture model using
MATLAB and MTEX. Use the resulting ``orientations`` parameter in visualisation
or microstructure-generation tasks. This schema samples orientations; it does
not create a voxelised volume element. Return to :doc:`sample_texture` for the
objective overview.

Requirements
------------

Configure ``matlab`` with MATLAB and MTEX available. The examples use
``execution_mode: script``, which selects the ``run_mtex`` executable label.
This label must invoke the MatFlow MATLAB script with its input and output paths
and make the supporting MTEX functions available. A normal Python environment
is insufficient; see :doc:`../install/environments/existing-software` for registration.

The schema also declares ``compile`` and ``precompiled`` execution modes, using
``compile_mtex`` / ``run_compiled_mtex`` and ``run_precompiled_mtex`` respectively.
Those modes require the corresponding compiler or platform-specific program
and runtime setup; the examples below use script mode only.

Inputs and output
-----------------

Expand an input to see its declared type, shape constraints, task default and
example input entries. These panels reuse the parameter definitions and value
class annotations from the same source snapshot as the schema. Parameter-wide
constraints can be broader than this method's requirements; the guidance below
uses three-dimensional examples. A ``null`` task default is shown separately
from any parameter-level validation.

.. container:: task-input-docs

   .. include:: _sources/inputs-sample_texture_random_mtex.rst.inc

``execution_mode`` uses the strings ``script``, ``compile`` or ``precompiled``
as selected by this schema's action rules. It has no separate parameter-level
validation definition in the recorded source.

The output is an ``orientations`` parameter, including orientation data,
representation metadata and unit-cell alignment. Sampling is stochastic: check
the number of orientations and their distribution rather than expecting exact
quaternion values. Increasing sample size does not create a different phase or
change the chosen symmetries.

Example parameterisations
-------------------------

These are complete, single-task workflow templates. Save each downloaded file
in a writable directory and run it using your configured execution resources.
The YAML and input selection have been checked against the schema. MATLAB/MTEX
execution has not been verified as part of this documentation change.

A small sample for checking integration
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use 100 orientations to check that MATLAB starts, MTEX loads and the result can
be read back into MatFlow.

:download:`Download the 100-orientation example <examples/texture-random-100.yaml>`

.. literalinclude:: examples/texture-random-100.yaml
   :language: yaml

.. code-block:: console

   matflow go texture-random-100.yaml --wait
   matflow show -1 --outputs

A larger sample for comparison
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use 1000 orientations to compare the sampling variability with the smaller
sample. Finite samples can show apparent texture; compare distributions and
repeat runs before interpreting that as a material feature.

:download:`Download the 1000-orientation example <examples/texture-random-1000.yaml>`

.. literalinclude:: examples/texture-random-1000.yaml
   :language: yaml

.. code-block:: console

   matflow go texture-random-1000.yaml --wait
   matflow show -1 --outputs

The output table summarises the orientation data. Use the complete
:doc:`../workflows/sample_texture_random` workflow to add pole-figure
visualisation. When passing orientations into
:doc:`generate_volume_element_from_statistics`, decide whether you want direct
assignment to grains or ODF-based sampling; those have different meanings.

Schema definition
-----------------

.. literalinclude:: _sources/sample_texture_random_mtex.yaml
   :language: yaml

Calculation script
------------------

.. literalinclude:: _sources/scripts/mtex/sample_texture_random.m
   :language: matlab

See :doc:`sources` for snapshot provenance and validation limits. For failed
runs, inspect status with ``matflow show -1 -f`` and locate MATLAB output using
:doc:`../user-guide/workflow-structure`.
