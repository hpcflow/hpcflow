Explore other demo workflows
============================

Before exploring other demos, complete :doc:`../first-run`.
Use this page to choose another demo once that path is working.

List the installed demos and copy one by its listed name:

.. code-block:: console

   hpcflow demo-workflow --list
   hpcflow demo-workflow copy DEMO_NAME .

Replace ``DEMO_NAME`` with a name from the list, without adding a file extension.
Copying prints a template filename for single-file demos or a directory for
bundled demos. Inspect that copy and its required environments before running it;
some demos require software beyond the Python package.

When the requirements are satisfied, replace ``COPIED_TEMPLATE`` below with the
printed file or directory path:

.. code-block:: console

   hpcflow go COPIED_TEMPLATE --wait
   hpcflow show -1 -f

Use ``hpcflow show --legend`` for the status legend, or
``hpcflow show -1 --outputs`` for saved output parameters.

To cancel a running workflow:

.. code-block:: console

   hpcflow cancel WORKFLOW_REF

Replace ``WORKFLOW_REF`` with the workflow path or the local ID shown by
``hpcflow show``. Inspect the jobscript output and error files if execution fails;
see :doc:`../workflow-structure`. Continue with :doc:`../features/tasks` to understand
a template, or :doc:`../hello-world` for an optional schema-writing exercise.
