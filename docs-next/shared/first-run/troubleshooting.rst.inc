If something goes wrong
-----------------------

**A script cannot be found.** Keep the copied scripts beside the matching YAML file.
For a local template file, relative ``<<script:...>>`` paths are resolved from the
template's directory, including when you launch the CLI from another directory.
You do not need to set a script base directory for this example.

**A task fails after verification passes.** The check verifies Python execution,
not every action in a workflow. Inspect the workflow status and the jobscript
output and error files described in :doc:`workflow-structure`.

**The output directory already exists.** Choose a new workflow name for another
run. Keep the existing directory if you want to compare results; the commands
above deliberately do not overwrite it.

**The demo destination already exists.** Demo copying refuses to overwrite an
existing bundle. Choose another destination directory to keep any local edits.

**The directory has no matching template, or has several.** A directory named
``example`` must contain exactly one ``example.yaml``, ``example.yml``,
``example.json`` or ``example.jsonc``. Give the template file explicitly when you
need to choose between several matching formats.
