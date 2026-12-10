A **task schema** defines a reusable operation: its inputs, outputs and the
actions that perform the calculation. A **task** selects a schema and supplies
input values. An **element** is one case of that task.

Start by writing one case. Once it works, you can use the same schemas with
different values or generate many elements using :doc:`sequences`.

.. list-table::
   :header-rows: 1

   * - Put in the schema
     - Put in the task
   * - Which parameters the operation consumes and produces
     - Values for this use of the operation
   * - Commands or scripts that perform it
     - Sequences and execution resources for these cases
   * - Required executable and environment names
     - Choices specific to this workflow

The example below connects calculation tasks. Each script returns a dictionary whose keys
match the schema's output parameter names. Later tasks consume those outputs,
so the workflow records the dependency rather than relying on a shared working
directory.
