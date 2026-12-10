If something goes wrong
-----------------------

**The application command is not found.** Reactivate the Python environment used
for installation and check the application's ``--version`` output. The CLI must
be available before configuring its execution environment.

**The saved Python environment conflicts with setup.** You may be running setup
from a different virtual environment, or already have a custom ``python_env``.
Inspect the saved definition before accepting changes. Use ``--replace`` only
when you intend to update it. New workflows using that name can then select the
updated definition.

**Verification reports an import error or version mismatch.** Check the reported
interpreter and application paths. Ensure that the execution environment contains
the same application and hpcflow versions as the submitting installation. If you
have moved or recreated a virtual environment, inspect and update its saved
definition, then verify again.

**Verification cannot start the shell.** Check that the configured Bash or
PowerShell shell is available locally. Software working in an interactive terminal
does not guarantee that its activation commands work in a job shell.

