Import a tensile test from CSV
==============================

**Theme:** :doc:`experimental-data`. **Software:** Formable and its Python dependencies.
**Validation:** the YAML and task selectors were checked against the recorded
source revision. This page does not report a verified execution.

Read a tensile-test dataset into a ``tensile_test`` parameter for later analysis
or fitting. This single-task example is useful for checking file parsing and
units before connecting experimental data to a simulation workflow.

Task sequence
-------------

``read_tensile_test_from_CSV`` reads engineering strain from column zero and
engineering stress from column one. The template declares stress in MPa and
passes CSV parsing options to the reader.

Prepare the example
-------------------

Configure ``formable`` with the ``python_script`` executable and required
packages. The template references
``<<demo_data_file:surfalex_tensile_test.csv>>``; obtain the matching demo data
or replace ``CSV_file_path`` with your own accessible CSV file. The download
contains the workflow definition, not the experimental data.

Review the delimiter, header/skip-row settings and zero-based column indices
against the actual file. Confirm whether strain is a fraction or a percentage
and how the reader handles that convention; do not infer units from the column
position alone.

Download the template below into a writable directory and configure the required
environments using :doc:`../install/environments/existing-software`. Review your local or cluster
resource settings before submission; see :doc:`../install/configuration/local-and-cluster`.

.. code-block:: console

   matflow go read_tensile_test_CSV.yaml --wait
   matflow show -1 -f
   matflow show -1 --outputs

Use an unused workflow name with ``--name`` for another submission. The output
table summarises structured values; inspect saved parameters and retained files
using :doc:`../user-guide/workflow-structure` when you need the full data.

Interpret and adapt
-------------------

Inspect the parsed stress/strain data for the expected sample count, ordering,
units and physical range. A completed task confirms the reader ran; it does not
establish that the correct columns or units were chosen.

Keep the original data with the parsing settings so later calibration can be
traced back to the measurement. Use :doc:`calibration` for fitting patterns;
:doc:`lm_fit_toy_model` starts with synthetic reference data rather than this
CSV and is not automatically wired to consume its output.

Template and source
-------------------

.. include:: _sources/read_tensile_test_CSV.rst.inc

.. literalinclude:: ../examples/read_tensile_test_CSV.yaml
   :language: yaml
