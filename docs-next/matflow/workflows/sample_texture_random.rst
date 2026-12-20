Sample a random texture and plot pole figures
=============================================

**Theme:** :doc:`texture`. **Software:** MATLAB and MTEX.
**Validation:** repository snapshot; MATLAB/MTEX execution was not verified here.

Generate a set of crystal orientations, then visualise their distribution with
pole figures. This separates orientation sampling from the spatial arrangement
of grains in a volume element.

How the tasks connect
---------------------

1. ``sample_texture_random_mtex`` samples 1000 orientations with cubic crystal
   and specimen symmetries.
2. ``visualise_orientations_pole_figure_mtex`` consumes the orientations and
   plots the [001], [101] and [111] pole directions without contours.

The orientation list is passed between tasks as one parameter value. It is not
1000 workflow elements. The :doc:`sampling-schema page <../tasks/sample_texture_random_mtex>`
describes the inputs and execution modes in detail.

Requirements
------------

Register ``matlab`` with MATLAB, MTEX and the executable labels needed by
both schemas. Check the execution mode supported by your installation; the
sampling schema's default in the recorded task catalogue is script mode.
A Python setup check does not verify the MATLAB/MTEX environment.
See :doc:`../install/environments/existing-software` for environment registration.

Run and inspect
---------------

Download the template below into a writable directory and review the symmetry
settings and number of orientations before submission:

.. code-block:: console

   matflow go sample_texture_random.yaml --wait
   matflow show -1 --outputs
   matflow show -1 -f

The first task saves an ``orientations`` parameter; the plotting task produces
visualisation files. Use :doc:`../user-guide/workflow-structure` to locate them.
The output table summarises arrays, so view the plots to inspect the distribution.

Compare samples
---------------

Try a smaller sample to check integration, then increase ``num_orientations``
while keeping the symmetries fixed. A finite random sample can show apparent
texture; compare repeated samples before interpreting isolated concentrations.
Change pole directions or contour settings only after checking those inputs for
the installed plotting schema.

To use the orientations in a microstructure, continue with
:doc:`microstructure`. Decide whether grain orientations should be assigned
from the sample directly or generated from an ODF, rather than treating those
operations as interchangeable.

Template and source
-------------------

.. include:: _sources/sample_texture_random.rst.inc

.. literalinclude:: ../examples/sample_texture_random.yaml
   :language: yaml
