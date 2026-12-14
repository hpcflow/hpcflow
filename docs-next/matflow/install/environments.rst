Choose execution environments
=============================

Installing MatFlow does not install every solver used by a workflow. Start with
:doc:`provisioning`: it provides the setup decision table, terminology, file
ownership, supported methods and verification limits.

Use ``matflow setup SITE`` for a supported cluster, or ``matflow env provision``
for individual local tools. Existing software can also be connected through this
path: for example, DREAM.3D accepts a distribution directory, and site recipes
can refer to existing modules or SIF images. Draft site profiles must currently
be exported from ``matflow-sites`` and supplied with ``--profile PATH``.

For the simple first-run Python demonstration, :doc:`configure` registers and
checks the active interpreter. This deliberately uses your current installation;
use UV provisioning when you need a managed dependency set.

An **environment** describes the commands a task can invoke. An **installation**
is the software behind those commands. An **implementation** describes how to
connect the two; a **catalogue** collects those recipes. See
:ref:`environment-provisioning-terminology` for the full definitions.

Legacy tool-specific setup commands are covered in :doc:`provisioning`, including
capabilities still awaiting migration. Advanced manual definitions registered
through ``environment_sources`` remain supported, but do not automatically gain
provisioning records or runtime checks.

See :doc:`../user-guide/features/environments` for task environment specifiers.
