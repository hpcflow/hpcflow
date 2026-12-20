What is retained?
-----------------

Successful provisioning saves environment definitions, including their executable
commands, and a **resolution record**:
selected recipe, dependency-lock contents and hashes, platform, installation
location, tool version and verification results. Each submission embeds its
selected environments and their provisioning records. Access a record through
``workflow.submissions[index].environments.get(name=...).provisioning``.
Its ``installation`` section retains the provisioning-time details; an additional
``submission`` section records the capture time and refreshed Git revision and
dirty status for editable sources. Prior submissions keep their own snapshots.

This refresh observes Git state; it does not re-verify the installation or archive
source files, patches or untracked content. Edits after submission can still affect
execution. Replaying a saved resolution is future work.

An unchanged managed installation is reused and checked again. A failed new UV
installation is removed before an environment definition is registered; Docker
images remain cached in the daemon. Imported definitions are not checked. Loading
a template or generating its workflow diagram does not provision software.

.. _provisioning-check-before-submitting:

Check before submitting
-----------------------

Environment checks run by default before jobs launch, controlled by the
``check_envs`` configuration item (default ``true``). Override this per submission
with ``--check-envs`` or ``--no-check-envs``::

    matflow go workflow.yaml --no-check-envs
    matflow workflow W submit --no-check-envs

Replace ``W`` with the workflow file or saved workflow directory appropriate to
the command.

Use ``workflow.submit(check_envs=False)`` from Python, or call
``submission.check_environments()`` to return reports without submitting. The
``check_envs`` setting can also be set in application configuration or a
workflow's ``config`` block.
Checks use the saved environment definitions for outstanding jobs, rather than
selecting definitions from the catalogue again. All pending submissions are
checked before any jobs launch.

Python checks exercise the saved executable, setup, declared imports and required
application versions; UV checks also verify declared editable source locations.
Docker checks verify the pinned local image and run its readiness command.
Apptainer/Singularity checks verify the local SIF and readiness command. No packages
are installed, and missing images are not pulled. A failed check stops submission;
environments with no supported check are explicitly reported as unchecked. Checks
run on the submission host using the configured default shell, so they do not
establish batch-node readiness or cover every parallel executable variant.

For version checks, ``--warn-on-validation-failure ENVIRONMENT`` reports a failed
output validator as a warning for the named environment instead of an error.
Use it with ``setup`` or ``env provision`` to allow a validator mismatch during
provisioning, or with ``go`` or ``workflow submit`` for submission-time checks.
On submissions, environment checks must be enabled. A failed check command or
timeout remains an error. Repeat the option for multiple environments. For example,
when a local DAMASK build reports an outdated version string::

    matflow go W --warn-on-validation-failure damask

The warning override applies to that command only; it is not saved with the
environment definition.

.. _provisioning-runtime-versions:

Runtime Python environment versions
------------------------------------

Runtime Python inventories are recorded by default, controlled by the
``record_env_versions`` configuration item (default ``true``). Disable recording
for one submission with ``--no-record-env-versions`` on ``go`` or
``workflow add-submission``; ``--record-env-versions`` explicitly enables it.
Python APIs can set ``record_env_versions=False`` when adding a submission.

At jobscript start, each referenced environment with a ``python_script`` executable
is probed after its setup commands. The inventory includes the interpreter,
application versions when installed and the Python distributions. Probe failures
and timeouts are recorded as unavailable and do not stop the workflow. Identical
inventory content is stored once per submission, with jobscript observations
pointing to the saved record. This is runtime evidence, not proof that every
compute node has identical packages.

Inspect the records with::

    matflow workflow W show-env-versions
    matflow workflow W show-env-versions --dists

By default, the command shows one row per jobscript observation. Add ``--dists``
to list packages, ``--package`` to filter package names or patterns, and
``--check-provisioning`` to compare the inventory with the saved provisioning
record. Use ``--sub``, ``--js`` or ``--env`` to narrow the results, or ``--json``
for JSON output. The Python API is ``workflow.show_environment_versions(...)``.

The ``record_env_versions`` setting can also be set in application configuration
or a workflow's ``config`` block. Recording is a separate observation from
submission-time environment checks and does not change or install packages.
