.. jinja:: first_ctx

    Environment how-tos
    -------------------

    Actions within {{ app_package_name }} task schemas can declare dependencies on particular {{ app_package_name }} environments. For a task schema to be used within a runnable workflow, these environments must be defined on the user's machine (e.g. in a YAML file, that is pointed to in the app configuration via the ``environment_sources`` key).

    Set up local Python execution
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

    After activating the Python environment containing {{ app_name }}, run:

    .. code-block:: console

        {{ app_package_name }} env setup python

    This saves a ``python`` definition using the current interpreter and
    automatically registers its environment source file. Running the command again
    with the same setup, executables and secret names succeeds without rewriting
    the saved definition. If settings differ, the command fails and preserves the
    existing definition; use ``--replace`` to accept the new settings explicitly.
    All requested names are checked for conflicts before any are saved.

    {% if app_package_name == "hpcflow" %}
    Alternatively, provision a separate Python 3.13 environment with locked
    dependencies and a matching hpcflow version:

    .. code-block:: console

        hpcflow env provision python --dry-run
        hpcflow env provision python

    This leaves the submitting Python installation unchanged. Use ``--replace``
    if you want to replace an existing ``python`` registration.
    {% endif %}

    Verify local Python execution
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

    After configuring an environment, check it through its actual setup commands
    and ``python_script`` executable:

    .. code-block:: console

        {{ app_package_name }} env check python
        {{ app_package_name }} env check python --name my_python --import numpy

    The check runs locally in the configured Bash or PowerShell shell. It reports
    the interpreter, application location and version, and verifies that both the
    application and hpcflow versions match the submitting installation. Additional
    ``--import`` options check required Python modules. Failed checks return a
    nonzero exit status. ``--timeout`` bounds execution, and ``--json`` returns a
    machine-readable success report.

    The configured environment's setup commands are executed, just as for a
    workflow. No workflow or batch job is submitted and saved configuration is
    unchanged. This checks the current machine; it does not establish availability
    on compute nodes or validate external solvers.

    Importing environment recipes
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

    Environment definitions can be imported from a local or remote YAML file using ``env import``. The source file may contain multiple definitions; select one by name and, when needed, by its specifiers:

    .. code-block:: console

        matflow env import --remote environments/cambridge-CSD3-damask.yaml \
          --name damask \
          --specifier site cambridge-CSD3 \
          --specifier version 3.1.0 \
          --specifier build ib \
          --var sif_path /path/to/damask-grid_3.1.0-ib.sif

    The selected definition is saved to the configured environment source file. ``--var`` values are substituted into that definition only; unrelated recipes in the source file do not need their variables supplied. Imported environments are not run during import, but their setup and executable commands will run when used, so only import recipes from trusted sources.

    ``--remote`` resolves the path relative to the application's ``remote_import_dir`` option, which MatFlow sets to ``github://hpcflow:matflow-configs@main``. It requires a relative path and an application with that option configured. Without ``--remote``, local file paths and full remote URLs are used unchanged. The Python API also supports ``import_env_from_file(..., remote=True)``.

    The ``remote_import_dir`` config item overrides the app-level default for both environment and configuration imports. It accepts a local directory or an fsspec URL, like ``data_dir``.

    Use multiple versions of the same software
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

    Disambiguating between {{ app_package_name }} environments with the same name
    #############################################################################

    Sometimes it's useful to have available multiple versions of the same external software. For example, when a new release of that software becomes available, you might like to use the new release whilst still having the older version available for comparison. To facilitate this in {{ app_package_name }}, environments can be associated with arbitrary key-value metadata, under the ``specifiers`` attribute. A common ``specifier`` would be a ``version`` string. When the environment is defined in a YAML file, it might look like this:

    .. code-block:: yaml

        - name: analysis
          specifiers:
            version: 1.2.3-alpha
          executables:
            - label: my_executable
              instances:
                - command: my_executable.exe
                  parallel_mode: null
                  num_cores:
                    start: 1
                    stop: 4

    Set ``stop: null`` for an executable that can run in a job with any core count at or above ``start``. This does not change how the executable is launched.
        
    In this way, we can then also define another ``analysis`` environment with a different version specifier (or any other simple arbitrary key-value pairs).

    Using environment specifiers within task schemas
    ################################################

    Environment specifiers within action environments
    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

    Environment specifiers can be used within task schema actions to tell {{ app_package_name }} to only use an environment that matches those specifiers. For example, in this YAML task schema definition, the sole action requires an environment named ``analysis``.

    .. code-block:: yaml

        - objective: my_task
          inputs:
            - parameter: p1
          outputs:
            - parameter: p2
          actions:
            - environments:
                - scope:
                    type: any
                  environment: analysis
              commands:
                - command: echo "$((<<parameter:p1>> + 100))"
                  stdout: <<parameter:p2>>

    If we wanted to also match against specifiers, we could write the task schema like this, where the ``environment`` key within ``actions -> environments`` is now a mapping that must include the ``name`` key, and may include any arbitrary environment specifiers:

    .. code-block:: yaml

        - objective: my_task
          inputs:
            - parameter: p1
          outputs:
            - parameter: p2
          actions:
            - environments:
                - scope:
                    type: any
                  environment:
                    name: analysis
                    version: 1.2.3-alpha                        
              commands:
                - command: echo "$((<<parameter:p1>> + 100))"
                  stdout: <<parameter:p2>>

    However, usually it is not necessary to add specifiers to the task schema actions, because doing so restricts the applicability of the schema.

    Passing environment specifiers to action scripts
    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
    
    We can also pass the selected environment specifiers to a script using the ``script_pass_env_spec`` option that is available for actions, input-file generators, and output file parsers:

    .. code-block:: yaml

        - objective: my_task
          inputs:
            - parameter: p1
            - parameter: p2
          outputs:
            - parameter: p3
          actions:
            - script: <<script:path/to/script.py>>
              script_data_in: direct
              script_data_out: direct
              script_exe: python_script
              script_pass_env_spec: true # <--- include an argument `env_spec` with the inputs passed to the script
              environments:
                - scope:
                    type: any
                  environment: analysis

    In this example, the user might write their workflow template like this:


    .. code-block:: yaml

        tasks:
          - schema: my_task
            environments:
              analysis:
                version: 1.2.3-alpha
            inputs:
              p1: 101
              p2: 201
            
    ...in which case, the script's snippet function would receive an additional argument, ``env_spec``, with the value: ``{"name": "analysis", "version": "1.2.3-alpha"}``.

    Environment specifiers within script paths
    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

    .. _environment_specifiers_in_script_paths:

    Specifier values can be referenced within script paths within action definitions. For example, here we expect the script to exist in a sub-directory named according to the ``version`` specifier of the environment:

    .. code-block:: yaml

        - objective: my_other_task
          inputs:
            - parameter: p1
          outputs:
            - parameter: p2
          actions:
            - environments:
                - scope:
                    type: any
                  environment: solver
              script: <<script:path/to/<<env:version>>/script.py>>                
              script_exe: python_script

    Defining environment presets
    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^

    Task schemas may include an ``environment_presets`` block, which should be a mapping between environment preset names, and a block of environment specifiers to use for that preset. In the example below, we define three environment presets. The first one, with only an empty string as its name, will be used by default if no environment preset is selected by the user in their workflow template (using the task ``env_preset`` key). The other two presets are named `stable` and `latest`, and correspond to using different versions the the environment ``solver``.

    .. code-block:: yaml

        - objective: my_other_task
          inputs:
            - parameter: p1
          outputs:
            - parameter: p2
          actions:
            - environments:
                - scope:
                    type: any
                  environment: solver
              script: <<script:path/to/<<env:version>>/script.py>>                
              script_exe: python_script
          environment_presets:
            "":
              solver:
                version: "1.2.2"
            stable:
              solver:
                version: "1.2.2"
            latest:
              solver:
                version: 1.2.3-alpha

    Selecting environment specifiers within workflow templates
    ##########################################################

    For the end-user, there are multiple ways to select environment specifiers within their workflow template. At the task level, there are three ways to change which environments are selected:

    #. Using the ``env_preset`` key if available. This should be a string corresponding to the presets defined in the task schema via the ``environment_presets`` block (presets may not be defined, however!). For example: 

       .. code-block:: yaml

        tasks:
          - schema: my_other_task
            env_preset: stable
            inputs:
              p1: 101

    #. Using the ``environments`` key. This should be a block that maps environment names to specifiers that should be used when matching against the environments defined on the submit machine. For example, in the YAML workflow template below, we specify that for all actions of the ``my_other_task`` schema that require the ``solver`` environment, we should choose the environment definition that has a ``version`` specifier set to ``"1.2.2"``.

       .. code-block:: yaml

          tasks:
            - schema: my_other_task
              environments:
                solver:
                  version: "1.2.2"
              inputs:
                p1: 101
            
    #. Using the ``resources`` key. This provides the greatest degree of control, but is more verbose. Using the ``resources`` block, we can select different environment specifiers for different action scopes. In the example below we select the environment specifiers for the ``any`` action scope (which applies to all actions), but this could be refined if required:

       .. code-block:: yaml

          tasks:
            - schema: my_other_task
              resources:
                any:
                  environments:
                    solver:
                      version: "1.2.2"
              inputs:
                p1: 101

    Environment specifiers can also be chosen at the workflow-template level, using similar keys:

    #. Using the template-level ``env_presets`` (note: plural) key. This should be a string or a list of strings. For each task, the first applicable template-level ``env_preset`` is applied if no task-level ``env_preset`` or ``environments`` are specified.

       .. code-block:: yaml

           env_presets: stable
           tasks:
             - schema: my_other_task
               inputs:
                 p1: 101

    #. Using the template-level ``environments`` key. This has the same format as the task-level ``environments`` key; namely a mapping between environment names and specifiers that should be used for that environment.

       .. code-block:: yaml
 
           environments:
             solver:
               version: "1.2.2"              
           tasks:
             - schema: my_other_task
               inputs:
                 p1: 101

    #. Using the template-level ``resources`` key.

       .. code-block:: yaml
 
           resources:
             any:
               environments:
                 solver:
                   version: "1.2.2"              
           tasks:
             - schema: my_other_task
               inputs:
                 p1: 101

    Environment specifiers within sequences
    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

    Sequences can be used with paths ``env_preset`` and starting with ``environments`` (and ``resources.any.environments``) to generate multiple task elements that use different environment specifiers:
    
    .. code-block:: yaml
          
        tasks:
          - schema: my_other_task
            inputs:
              p1: 101 
            sequences:
              - path: env_preset
                values: 
                  - stable
                  - latest


    .. code-block:: yaml
          
        tasks:
          - schema: my_other_task
            inputs:
              p1: 101 
            sequences:
              - path: environments.solver.version
                values: 
                  - "1.2.2"
                  - 1.2.3-alpha


    .. code-block:: yaml
          
        tasks:
          - schema: my_other_task
            inputs:
              p1: 101 
            sequences:
              - path: resources.any.environments.solver.version
                values: 
                  - "1.2.2"
                  - 1.2.3-alpha

    Provision execution environments
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

    Environment provisioning can create and verify Python execution environments
    before registering their definitions. It uses a private, pinned UV executable
    by default and a site-maintained requirements lock containing package hashes.

    .. code-block:: console

        {{ app_package_name }} env provision provisioning/site.yaml --remote --dry-run
        {{ app_package_name }} env provision provisioning/site.yaml --remote

    A site profile can select implementations and combine configuration import with
    provisioning:

    .. code-block:: console

        {{ app_package_name }} setup cambridge-CSD3 --dry-run
        {{ app_package_name }} setup cambridge-CSD3

    The dry run shows the resolved profile and environment plan without changing
    configuration or installing software. When applying setup, use ``--show-log``
    to stream the saved setup log to stderr instead of showing the spinner.
    Use ``--json`` for a machine-readable summary on stdout.

    With provisioning metadata, setup provisions the site selections and the
    referenced catalogue's Python-only suite. Site selections take precedence
    by environment name, and Python environments with compatible locks share an
    installation. Profiles without provisioning metadata import configuration
    only.

    A site selection manifest that references a site-local catalogue replaces
    the built-in catalogue for that setup; it does not fall back to built-in
    definitions for missing environments. A nearby ``catalogue.yaml`` is ignored
    unless referenced. To reuse application-provided definitions and add site
    environments or implementations, reference ``builtin://catalogue.yaml`` in
    the selection manifest and declare the additions there.

    MatFlow loads published site profiles directly; no separate profile export is
    required. Supply site-specific variables with ``--var NAME VALUE`` (for example,
    ``--var sif_path /path/to/damask.sif`` for Cambridge CSD3).
    Use ``--profile PATH`` to override the default with a local profile and
    ``--root PATH`` to select a persistent installation directory accessible from
    compute nodes. Repeat runs
    reuse unchanged installations and verify them again. Conflicting definitions
    require ``--replace``. The check runs on the current machine; it does not submit
    a scheduler job or verify external solvers.

    Provisioning manifests and site profiles can contain commands which run during
    setup and workflow execution. Use trusted sources, as with environment imports.

    Applications can also ship a catalogue under ``data/environments``. Select a named
    version from that catalogue without specifying a source file:

    .. code-block:: console

        {{ app_package_name }} env provision --name damask_parse --specifier version 3.0.0a7 --dry-run

    This requires the application to provide that definition and its lock files.
    Several environment names may share one installation. Successful provisioning
    returns a resolution record containing the selected recipe, dependency lock,
    hashes and verification report. Archive that record with the workflow when
    retaining its execution provenance; automatic attachment is not yet available.

    For checkout-based development and CI, a UV environment can use the application
    and SDK sources being tested:

    .. code-block:: console

        {{ app_package_name }} env provision --name python --editable /path/to/app

    Repeat ``--editable PATH`` for each project, including the SDK and dependencies
    such as Formable. Names are read from project metadata. The hashed dependencies
    are installed first, followed by editable projects without dependency resolution.
    Dependency compatibility, source locations and normal checks must still pass.

    These installations are separate from ordinary locked installations. Their
    resolution records mark the source as mutable and record Git revision and dirty
    status where available; the records do not freeze later checkout changes.
    Replacing an existing registered definition requires ``--replace``.

    Selected provisioning records are copied into each submission's environments,
    accessible via ``environment.provisioning``. Its ``submission`` section captures
    fresh Git revision and dirty status for each editable source. This does not
    archive source files or prevent changes after submission.

    Application-aware locks contain third-party dependencies only. Provisioning
    installs the exact submitting application and SDK versions separately, recording
    their wheel hashes. Both versions contribute to installation identity. Before
    publication, repeat ``--wheel PATH`` to supply matching candidate wheels; a
    package can use either a wheel or editable override. The release validation
    gate uses candidate wheels and runs before publication.

    Applications can register ``EnvironmentProvisioner`` subclasses using the
    ``env_implementation_classes`` application option. Catalogue ``type`` selectors
    choose a registered class while the method key (for example ``docker``) remains
    available to site preferences. MatFlow owns its DAMASK Docker runtime policy;
    the SDK also provides generic UV, Docker and imported-definition classes.

Checks before submission
------------------------

By default, available runtime checks run before launching jobs. This is controlled
by the ``check_envs`` config item (default ``true``), and can be overridden per
submission::

    {{ app_package_name }} go workflow.yaml --no-check-envs
    {{ app_package_name }} workflow /path/to/workflow submit --check-envs

The Python equivalent is ``workflow.submit(check_envs=False)``. Saved environments
for outstanding jobs are checked before any pending submission launches. Failed
checks stop submission. Unsupported environments are reported explicitly.
Python checks exercise the interpreter, imports and application versions; provisioned
UV environments also check declared editable sources. Docker checks verify the
local pinned image and run its readiness command. Checks never install packages
or pull images. They run on the submission host with the default shell, and do
not establish batch-node readiness. With checks disabled, submission is unchanged.
