Choose execution environments
=============================

Installing MatFlow does not install every solver used by a workflow. Start with
:doc:`provisioning`: it provides the setup decision table, terminology, file
ownership, supported methods and verification limits.

On CSF3 or CSD3, use :ref:`quick-start-known-sites` to configure the cluster and
its environments together. For individual tools, use ``matflow env provision``.
Existing software can also be connected: for example, DREAM.3D accepts a
distribution directory, and site recipes can refer to existing modules or SIF images.

The Python task environments are covered by the :ref:`quick setup <quick-setup>`
(``matflow env provision --all-python``). To use your current interpreter
instead, without a managed dependency set, see :doc:`../configuration/python`.

Common solver setups:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Software
     - Setup
   * - :doc:`damask`
     - Choose a managed installation, use a SIF image, or register a native build.
   * - DREAM.3D
     - Supply an existing distribution directory; see :ref:`provisioning-dream3d`.
   * - MATLAB / MTEX
     - Connects to an existing MATLAB or MATLAB Runtime installation; see
       :ref:`provisioning-matlab`.
   * - Python MTEX
     - See :ref:`below <python-matlab-mtex>`.

An **environment** describes the commands a task can invoke. An **installation**
is the software behind those commands. An **implementation** describes how to
connect the two; a **catalogue** collects those recipes. See
:ref:`environment-provisioning-terminology` for the full definitions.

Legacy tool-specific setup commands are covered in :doc:`provisioning`, including
capabilities still awaiting migration. Advanced manual definitions registered
through ``environment_sources`` remain supported, but do not automatically gain
provisioning records or runtime checks.

.. _python-matlab-mtex:

Python and MATLAB MTEX environments
-----------------------------------

The Python MTEX task schemas use the separate ``mtex`` environment. It is
included in ``matflow env provision --all-python``, or provision it alone with
``matflow env provision mtex``. Its locked Python MTEX 1.0.0 stack requires
Python 3.13 and is separate from the MATLAB toolbox.

The MATLAB-based MTEX schemas continue to use ``matlab``. That environment
connects to an existing MATLAB/MTEX installation or MATLAB Runtime; it does not
install the MATLAB software.

See :doc:`/user-guide/features/environments` for task environment specifiers.
