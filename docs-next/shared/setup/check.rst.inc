Setup is a prerequisite for running Python tasks on this machine. You can repeat
the same setup command: if the saved definition matches, it succeeds without
rewriting it. If a different definition already exists, the command reports the
conflict and leaves it unchanged. See the troubleshooting section below before
replacing a definition used by other workflows.

Verify the setup
----------------

The next command runs the configured setup commands and ``python_script``
executable through the local job shell. It checks that Python can import the
application and that the application and hpcflow versions match the submitting
installation. It does not submit a workflow or batch job, or change configuration.
