Task source snapshots
=====================

The production-schema pages use checked-in copies of selected MatFlow schemas,
parameter definitions, value classes and calculation scripts. Normal documentation builds read these files without
importing MatFlow, requiring a sibling checkout or installing external solvers.
The teaching-schema pages continue to use their versioned demo snapshots.

:download:`Download the production snapshot manifest <_sources/manifest.json>`
for the repository commit, source paths, local-change flag and SHA-256 hashes.
Hashes use UTF-8 content with normalised newlines. The selected schemas and
scripts came from unchanged files at the recorded commit; unrelated working-tree
changes are not included. Older environment names ending in ``_env`` are
preserved in these snapshots and resolve to the same environments as the
unsuffixed names used in current examples.

.. literalinclude:: _sources/manifest.json
   :language: json

Refreshing the catalogue
------------------------

From the hpcflow repository root, with MatFlow checked out alongside it:

.. code-block:: console

   python docs-next/sync_task_catalogue.py

Use ``--matflow-repo PATH`` for another layout. The command refreshes only the
selected production definitions and scripts, recording their provenance separately
from the workflow gallery. It also regenerates the input panels using Valida,
the renderer used by the existing parameter reference. Run the refresh in a
development environment with ``valida`` installed; normal docs builds do not
need that dependency. It leaves authored explanations and example YAML
unchanged so schema changes can be reviewed against them before adoption.

Input types, list lengths, nested constraints and parameter-level examples come
from the parameter definitions. Required inputs and defaults come from the task
schema. Structured inputs show annotations read from their value classes without
importing MatFlow. Contextual YAML entries come from the complete task examples
and ``tasks/input-examples.yaml``. Their hashes are recorded so input panels
cannot silently drift from the examples they describe.

Some schema inputs, such as ``execution_mode``, have no parameter-level validation
definition in the recorded source. The panels say so explicitly; task action
rules and script requirements can still constrain how those values are used.

Validation scope
----------------

Documentation checks verify snapshot hashes and that each complete example
selects the documented schema, supplies its required inputs and uses recognised
input names. The statistical-generation examples were also reviewed against
the pipeline generator's phase, size-distribution and ODF settings.

These checks do not execute DREAM.3D, MATLAB or MTEX, test a particular solver
version (including DAMASK's Python grid operations), or validate generated microstructures. Configure and verify the required
software on your machine before using the examples in a study.
