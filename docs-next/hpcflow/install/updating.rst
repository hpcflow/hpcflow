Update and alternative installs
===============================

Update within the virtual environment:

.. code-block:: console

   python -m pip install --upgrade --pre hpcflow

If you :doc:`provisioned a managed Python environment <environments/provisioning>`,
run ``hpcflow env provision python --replace`` after upgrading so new submissions
use a matching hpcflow version. Use the same ``--root`` if you set one originally.

Read the release notes before changing the version used by a research project.
Record package and solver versions alongside the workflow, and keep matching |app|
versions in submission and execution environments.

Binary distributions, when available, are listed on the project's
`GitHub releases <https://github.com/hpcflow/hpcflow/releases>`_.
Choose the correct platform and read the release-specific instructions.
The Python package is the recommended route in the existing documentation.

For an editable checkout, see :doc:`../development/contributing`.
