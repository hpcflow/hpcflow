Update and alternative installs
===============================

Update within the virtual environment:

.. code-block:: console

   python -m pip install --upgrade --pre matflow

Provisioned environments contain the MatFlow version that was installed when
they were created, so reprovision them after upgrading. Check which ones are out
of date:

.. code-block:: console

   matflow env status

Each stale environment is listed with a command to reprovision it, including
its implementation method and ``--replace`` to update its saved definition.
Commands don't include ``--var`` values; repeat any you used originally. To
reprovision all the Python environments at once:

.. code-block:: console

   matflow env provision --all-python --replace

Older installations are left in place. Preview and then remove those no longer
referenced with ``matflow env clean`` and ``matflow env clean --apply``.

Read the release notes before changing the version used by a research project.
Record package and solver versions alongside the workflow, and keep matching |app|
versions in submission and execution environments.

Binary distributions, when available, are listed on the project's
`GitHub releases <https://github.com/hpcflow/matflow/releases>`_.
Choose the correct platform and read the release-specific instructions.
The Python package is the recommended route in the existing documentation.

For an editable checkout, see :doc:`../development/contributing`.
