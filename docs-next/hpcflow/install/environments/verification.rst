Check and record environments
=============================

hpcflow checks the selected environment definitions before submitting a workflow
by default. These checks run on the submission host; they do not prove that
external software is available on compute nodes.

Python package versions used at run time are recorded by default. To inspect
them for a workflow, run::

    hpcflow workflow WORKFLOW show-env-versions

The ``check_envs`` and ``record_env_versions`` configuration options control
these behaviours. Their defaults are ``true``; command-line options can
override them for an individual submission.
