The built-in ``matlab`` offers an ``existing`` implementation. It connects to
software you have already installed; it does not install MATLAB, MTEX or Runtime
and does not activate a licence. For MATLAB with MTEX::

    matflow env provision matlab --var matlab_path "C:\Program Files\MATLAB\R2024b" --var mtex_path "C:\software\mtex"

Use the actual installation paths for your system; the example release name does
not select or verify a MATLAB version. For running precompiled tools with only
MATLAB Runtime::

    matflow env provision matlab --var matlab_runtime_path /opt/MATLAB/Runtime/R2024b

Both paths support ``--dry-run``. The full installation provides ``run_mtex``;
when ``bin/mcc`` (Bash) or ``bin/mcc.bat`` (PowerShell) exists it also provides
``compile_mtex`` and ``run_compiled_mtex``. ``run_precompiled_mtex`` is available
when Runtime is supplied, defaulting to the MATLAB directory for full installs.
Runtime-only setup does not advertise MATLAB or compilation commands.

Planning validates local directories and the selected MATLAB executable. Compiler
availability is captured in the recipe so its executable interface cannot silently
change between planning and registration. Paths are checked again before saving.
This is a filesystem check, not an execution check: setup reports ``verified: false``
and ``--check-envs`` reports the environment as unchecked. No MATLAB process,
licence checkout or compiled program is run. Native execution, compiler licensing,
MTEX compatibility and deployment-runtime compatibility still require validation
on the execution system. Existing installations are not copied, hashed or frozen.

For a module-managed cluster installation, continue using the site's recipe and
launch policy rather than inventing local installation paths. The retired
``env_configure_matlab`` helper raises ``NotImplementedError`` with the replacement
command; it no longer constructs definitions.
