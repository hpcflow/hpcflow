An **environment** is a named execution interface used by tasks. The registered
environment definition specifies setup commands, executable labels and supported
core counts. Specifiers distinguish definitions with the same name, such as
different software versions.

The environment name is separate from the **installation** of the software it
uses. An **implementation** is a recipe for providing that software; a
**catalogue** groups available definitions, implementations and dependency locks.
See :ref:`environment-provisioning-terminology` for examples and the distinction
between an environment definition and a Python virtual environment.

Request a software version when the computation depends on it. Avoid fixing
versions in a reusable schema unless necessary. A version alone does not identify
a particular implementation or installation; retain the resolution record when
recording execution provenance. See the installation section for a minimal
executable definition.
