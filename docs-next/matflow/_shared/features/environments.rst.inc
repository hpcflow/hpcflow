An **environment** is a named execution interface used by tasks. The registered
environment definition specifies setup commands, executable labels and supported
core counts. Specifiers distinguish definitions with the same name, such as
different software versions.

Use names without an ``_env`` suffix in new definitions and templates. Existing
names such as ``python_env`` still resolve to the same environment as ``python``.

The environment name is separate from the **installation** of the software it
uses. An **implementation** is a recipe for providing that software; a
**catalogue** groups available definitions, implementations and dependency locks.
See :doc:`../../install/environments/existing-software` for an example and the
distinction between an environment definition and a Python virtual environment.

Request a software version when the computation depends on it. Avoid fixing
versions in a reusable schema unless necessary. A version alone does not identify
a particular implementation or installation; retain the resolution record when
recording execution provenance. See the installation section for a minimal
executable definition.
