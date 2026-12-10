
<a name="v0.5.0"></a>
## [v0.5.0](https://github.com/hpcflow/hpcflow/compare/v0.4.0...v0.5.0) - 2026.12.09

### ⚡ Performance Improvements

* avoid repeated array-output chunk decompression

### ✨ Features

* support directory demos and display workflow output tables
* add local Python environment verification
* add remote import directory for config and env imports
* add environment recipe import

### 🐛 Bug Fixes

* use the build virtualenv for frozen Python-check tests
* retain demo scripts and verify Python in frozen builds
* trigger releases from accepted branch pushes
* make Python environment setup repeatable
* resolve local snippets relative to workflow templates
* support shared inodes in JSONLikeDirSnapShot.to_json_like
* separate chunk index variables for type checking

### 👷 Build changes

* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* **deps-dev:** bump the pip-dependencies group with 2 updates
* **deps-dev:** bump the pip-dependencies group across 1 directory with 6 updates


<a name="v0.4.0"></a>
## [v0.4.0](https://github.com/hpcflow/hpcflow/compare/v0.3.0...v0.4.0) - 2026.11.19

### Other changes

* merge develop into fix/show

### ♻ Code Refactoring

* unify array output storage in indexed records
* centralize defaulted configuration keys

### ⚡ Performance Improvements

* bundle member array outputs in shard archives
* optimise persistent output member reads
* one scheduler query per distinct scheduler in show
* more memory-efficient array output consolidation
* **show:** discard unrelated scheduler states when parsing slurm squeue
* **show:** track a run ID cursor to tell show where each jobscript item is
* **show:** more selective store reads of run states
* **show:** limit number of missing submission to 10 by default
* **show:** add instrumentation to monitoring commands
* **show:** use up to 4 threads to populate the show table

### ✨ Features

* support `<<var:...>>` substitution in config import
* resolve schema output multiplicity as persistent member sources
* allow input-driven schema output multiplicity
* add --follow option to stream jobscript output
* add workflow delete-on-completion option
* add workflow-template level inputs
* build-time workflow input references, calculations and creation info
* add CLI option `--ret-id` to print the local workflow ID
* add `workflow show-runs` CLI to help with debugging
* implement `ResourceSpec.scratch`, such that we can use node-local storage for execution working dirs
* implement `Config.move_scratch_to_workflow` which moves custom-scratch retained exec dirs to the workflow tree
* support partial reads of array outputs
* allow specifying resource references in input values
* **show:** improved registry management
* **show:** additional display run states: interrupted and unknown
* **show:** progressive show table using Rich `Live` display
* **show:** add `--view` option to control verbosity of reported action/element data
* **show:** report Slurm "configuring" (i.e node booting) state
* **show:** add `--use-cache` to re-format the show table without scheduler or workflow queries
* **show:** add show_scheduler_min_interval to help avoid overloading the scheduler
* **show:** add -1 as an alias for the latest submitted workflow
* **show:** support ID lists in show, cancel and unregister
* **show:** view defaults to auto when workflow refs are passed
* **show:** hide missing workflows by default
* **show-runs:** add filtering and useful run columns

### 🐛 Bug Fixes

* grouped sub-parameter values being shared under cache_ctx
* use seekable buffers for member array outputs
* un-modify changelog
* multi-thread race exposed by show in loading SDK classes
* un-modify changelog
* accidentally committed change to demo workflow
* parallel-worker (e.g. pytest) race
* un-modify changelog
* mark pytest_configure_node as optional
* set a sensible default for the temp dir used during array-output consolidation
* np.save use for numpy v1
* use `uint32` for IDs/indices in array output metadata
* test assumption about integer storage
* compat py3.10 `seekable`
* type checking
* store multiple data groups in each array output shard, corresponding to distinct shapes
* apply scratch relocation default to existing configs
* validate bounds in `_values_from_latin_hypercube`
* test on py3.10
* scratch does not affect jobscript hash
* validate `SubmissionRecord.workflow_name`
* show all submissions if a workflow ref is provided
* support zip and remotely-executed workflows in show
* missing scheduler-state icons
* redesign show command via new sdk/monitoring package
* type checking
* reading output parameters before they have a source run ID
* demo-data references are resolvable at build time and should be allowed in workflow inputs
* share array archives across output members
* distinguish whole outputs from singleton output members
* preserve independent tasks when merging jobscripts
* **show:** bugs windows and py3.10
* **show:** timed-out jobscripts will show interrupted run states
* **show:** truncate element ranges in detail view

### 👷 Build changes

* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* **deps:** bump actions/add-to-project
* **deps:** bump the pip-dependencies group with 3 updates
* **deps:** bump the pip-dependencies group with 6 updates
* **deps-dev:** bump types-paramiko
* **deps-dev:** bump types-psutil


<a name="v0.3.0"></a>
## [v0.3.0](https://github.com/hpcflow/hpcflow/compare/v0.2.0...v0.3.0) - 2026.10.21

### ♻ Code Refactoring

* for zarr store, encode all arrays in npz format by default, with option to disable per array
* rename `max_concurrency` to `max_scheduler_concurrency`
* rename `max_array_items` resource item to `max_concurrency`
* add run metadata to loop cache to speed up `add_iteration`
* use a separate array for run submission data
* use `set_coordinate_selection` in `_append_EARs`
* better chunking strategy in Zarr run metadata

### ⚡ Performance Improvements

* use store cache_ctx when preparing script inputs to reduce number of base-param file reads
* add more timers
* use nested directories/groups for parameter array data
* use a single chunk (usually) for tasks array
* use `parameters_metadata_cache` in `execute_run`
* add parameters_array_cache to cache user array Zarr groups
* an optimisation to `__apply_task_conditions`
* cache parameter sources Zarr array and chunks
* do not retrieve inputs values in write_script/program_data_in_files for direct format
* fix disasterous parameter sources array read pattern
* more `TimeIt`s and more descriptive `EAR.parents()`
* more comprehensive run-time instrumentation
* instrument run execution
* support a large number of app_std files
* more `TimeIt`s
* reuse `env_spec_hashable` in `_write_scripts`
* increase chunk sizes in metadata arrays
* tweaks to `get_element_iterations`
* speed up `PersistentStore.__split_pending`
* use a set for `PendingChanges.set_EARs_initialised`
* more `TimeIt`s
* improvements to `initialise_EARs`
* more `TimeIt`s
* more caching for `WorkflowLoop.add_iteration`
* add an LRU cache to `get_default_scheduler`
* add a fast path to environment specs
* allow using `with TimeIt("name")` within an existing profiling context
* implement a base-parameter file cache in Zarr store
* implement parameters_metadata_cache in Zarr store
* speed up `dict_values_process_flat`
* use a cache in `_get_relevant_paths`
* speed up `__get_cached_persistent_items` and `get_parameter_sources`
* batch up add_elements and add_element_iterations
* no need to deepcopy in `get_jobscript_hash` or `get_data_idx`
* use a set in `ObjectCache -> _get_recursive_deps`
* redesign base parameter storage to minimise number of files
* redesign run-metadata storage again to minimise number of files
* change time-it unit to ms and add more instrumentation
* expand store cache scope in `_add_submission`
* refactor `resolve_jobscript_dependencies`
* refactor `__get_task_index`
* lazily load element iterations
* batch up _update_loop_index and _update_iter_data_indices store writes
* pass relevant run metadata instead of run objects to `LoopCache`

### ✨ Features

* add random row sampling to file-based sequence value methods
* add `array_wrap_order` resource item for `max_array_size` wrapping
* consolidate array outputs before zipping by default
* add consolidate_array_outputs API and CLI
* implement task-schema and task file retention policies
* make execution dirs on demand, and delete after element-iteration finishes
* add `export_array_output` and CLI
* sort data in `get_array_output`
* compress array output npz files with zstandard
* add ArrayOutput obj
* experiment with saving output arrays to npz named by run_file_ID
* option `--modify-js` to modify generated jobscripts prior to subission
* implement `max_array_size`
* compatibility for max_array_items -> max_concurrency
* add resource item `max_array_size` [not yet impl.]
* add a preamble describing the run to the app-std file when first written
* support separate num_MPI_ranks resource item; fix [#841](https://github.com/hpcflow/hpcflow/issues/841)
* add `TaskCondition` to allow for conditional element-wise task execution
* add `from_tile` and `from_repeat` methods to `ValueSequence` etc.
* add `TaskSchema.parameter_dependencies` for adding explicity dependencies between tasks

### 🐛 Bug Fixes

* widen fixed-width string dtypes when appending array outputs
* issue legacy save_files deprecation warnings only once per process
* load workflows that predate the removal of action/parser `save_files`
* avoid legacy Zarr array groups for NPZ-only outputs
* missing test scripts
* require a working directory for actions that declare files
* keep task-level `save_files` out of the element set when loading templates
* type checking
* sort first by task insert ID in `get_array_output`
* type checking
* array output methods for zarr-zip store
* merge directives key-wise
* slurm partition selection
* support disable_array_outputs properly in YAML template parsing
* type checking
* cast ParameterPropagationMode in SchemaOutput
* allow unknown resource items in `ElementResources`
* allow unknown resource items (for forward compatibility)
* remove prints
* missing path in test `test_inapplicable_jobscript_action`
* merging task insert IDs in merge_jobscripts_across_tasks
* type checking
* early return in `ensure_max_array_size`
* jobscript dependencies when using `max_array_size`
* enforce `max_array_size` before merging jobscripts across tasks
* use native int in Zarr's get_jobscript_block_task_elements_map
* type checking
* type checking
* remove unused
* run pytest within file context
* remove debug prints
* more: add some debug prints for win pyinstaller testing
* add some debug prints for win pyinstaller testing
* bump pyinstaller to allow "allow intermixed nested sub-processes"
* use bugfix github support branch
* zarr method `_get_array_group_and_dataset`
* race condition in creating zarr array-parameter groups
* StoreEAR.update method
* update poetry lock
* type checking
* tests on windows
* switch back to main test CI branch
* macos jobscripts
* leaky config in tests
* make parent directories in `TimeIt.summarise_string`
* get_hash for (unordered) sets
* exception handling in TimeIt
* read/write param files for multiple output parameters from the same run
* type checking
* integration test failures
* type checking (really)
* type checking
* type checking (really, really)
* type checking (really)
* type checking
* rechunk tests
* remove unused variable
* submission data in `_update_runs`
* rechunk run metadata array when adding iterations, if necessary
* type checking
* start/end times of runs; and add run_time(_str) property
* `num_MPI_ranks` in jobscript hash
* validation of resource items in sequences; preserve case
* missing test scripts
* type checking
* support loop task references as task names when using meta-tasks
* type checking
* type checking
* more tweaks to output label handling
* test
* type checking again
* handling of output labels and improve some test utilities
* **slurm:** avoid duplicate partition directives

### 👷 Build changes

* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* keep major version at zero for breaking changes
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge in develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge in develop
* revert build-exes tag back to main
* update poetry lock
* merge in develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* set PATCH level bumps for other commit types including build
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* **deps:** bump the github-actions-dependencies group across 1 directory with 3 updates
* **deps:** bump the pip-dependencies group across 1 directory with 7 updates
* **deps:** bump the pip-dependencies group with 4 updates
* **deps:** bump the pip-dependencies group across 1 directory with 13 updates
* **deps:** bump the pip-dependencies group with 10 updates
* **deps:** bump the github-actions-dependencies group with 4 updates
* **deps:** bump the pip-dependencies group across 1 directory with 21 updates


<a name="v0.2.0"></a>
## [v0.2.0](https://github.com/hpcflow/hpcflow/compare/v0.1.0...v0.2.0) - 2026.05.04

### ✨ Features

* fix a typo and try to cleanly release from main

### 🐛 Bug Fixes

* try to fix version problems
* typo
* typo

### 👷 Build changes

* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]


<a name="v0.1.0"></a>
## [v0.1.0](https://github.com/hpcflow/hpcflow/compare/v0.0.1...v0.1.0) - 2026.05.04

### Other changes

* merge branch optimise/loops into refactor/jobscript
* add some more `TimeIt.decorator`s
* update gitignore
* bump deps
* merge branch develop into refactor/app
* merge branch fix/poetry-pre-commit into feat/config
* whitespace
* whitespace
* whitespace
* merge branch develop into feat/plugins
* merge branch fix/examples into feat/submission
* merge branch 'develop' into feat/submission
* merge branch 'develop' into feat/submission
* start work on generating jobscripts
* tweak powershell compress
* test bash compress
* Fix filenames in release testing
* correct error in release_testing
* Update permissions on compress script
* fix filenames in release_testing
* Add wf to main so appears in API
* Change to compress script (bash)
* re-add release_testing.yaml
* Update permissions on compress (bash)
* remove extra space
* Remove test workflows.
* rectify conflicting action ids
* test exisitng *win-dir.zip
* add renamed archive to release
* change compressed filename
* Test separate compress script
* tweaking if statement again
* tweak if statement
* fix if statement
* test zip win-dir right after build
* test zip on macOS
* tweak zip command
* remove extra space
* test zip win-dir before release
* test download to action root
* test macOS-dir in isolation
* Try download win-dir only
* Try artefact path beginning ./
* fix path to artifacts
* test specify full path to artefacts
* test softprops/action-gh-release[@v0](https://github.com/v0).1.13
* fix artefact names in relese step
* Add wf to main so appears in API
* Add workflow to test GH releasing

### ♻ Code Refactoring

* pytest fixtures
* add `FormatMixin` class to make defining custom `CompactException` formatters easier
* function for atomic overwrite of a YAML file
* move `env_configure_python` from matflow
* some warnings
* add `TaskSchema.get_action_parameter_flow` for reuse elsewhere, and use for validation
* remove unused exceptions
* extract out logic for validating the specified source
* extract out logic for finding input sources from tasks
* remove generate_test_programs workflow
* remove programs as template components
* more efficient `StoreParameter.decode`
* update PyPI project from `hpcflow-new2` to `hpcflow` and repo references to `hpcflow`
* defer a scipy import
* only store used type lookups
* sorting out `ValuesMixin` class
* move ValueSequence class methods to a separate module
* some jinja stuff
* small updates
* update builtin task schema action environments to more compact format
* tests of `Command.get_command_line` to use a utility func
* status
* another refinement
* use the walrus operator for conciseness
* refine shell and scheduler arguments
* correct a status position
* use sub-dirs for all files in submission dir
* remove unused imports
* store jobscript-block dependencies in arrays with zarr store
* remove commented-out
* use 2D array for run metadata to minimise number of files in one dir
* use a `NestedDirectoryStore` for the zarr metadata group
* add `_update_runs` Zarr store method
* store jobscript-block task-actions in arrays with zarr store
* store jobscript-block task-element mapping in arrays with zarr store
* store jobscript-block run IDs in arrays with zarr store
* rename zarr array for at-submit jobscript metadata
* remove pointless Jobscript attributes
* make some util funcs reusable in MatFlow
* batch up `set_EAR_start` and `set_EAR_end`
* batch up set_EAR_skip
* ElementResources repr method for re-use elsewhere
* remove some prints from `Jobscript.compose_combined_script`
* simplify
* rename `Action.script_is_python` to `Action.script_is_python_snippet`
* remove a print
* use env var in `Shell.format_save_parameter`
* change `ElementActionRun.compose_commands` signature in prep for refactor
* remove unused argument in `ElementActionRun.compose_commands`
* move loop termination check to `Workflow.execute_run`
* move submissions dir creation from `Submission.submit` to `Workflow._add_submission`
* remove unused
* remove unused/old abort run code
* use env vars for e.g. workflow path  when running scripts
* CD to execute directory within `Workflow.execute_run` instead of in jobscript
* return commands file path in `write_commands`
* load the run once in `execute_run`
* remove unused
* remove test file
* use `DeferredFileWriter` in `redirect_std_to_file`
* use shell loop for jobscript blocks (WIP: PS only)
* add `runs` to `DependencyCache` and option to include/excluderuns/iters/elements
* add `LoopCache` and use in `WorkflowLoop.add_iteration`
* add a cache for later use in `WorkflowLoop.add_iteration`
* remove unused method
* remove unused imports in task.py
* rename `ElementSet.envrionment` to `env_preset` to disambiguate from `environments`
* simplify `BaseApp._load_script`, allow arbitrary script/dir naming
* defer imports, fix [#610](https://github.com/hpcflow/hpcflow/issues/610)
* remove unused sentry dep
* white space
* remove unused
* reorg data files
* move example data files
* move `get_parameter_names` to `Action`
* move `ElementActionRun.compose_source` to `Action`
* remove unused
* Sync workflows and docs with remotes.
* conf.py include only app specific, and imports config_common
* of `WorkflowTask._get_merged_parameter_data`
* add Rule class
* user data dirs creation logic; and add user runtime dir
* remove another unused
* remove unused
* remove name from demo workflow_1
* remove unused module
* remove single-use method
* remove unused import
* add App.assign_core_classes
* add config callback_scheduler_set_up
* use existing utils func
* rename config_invocation_key -> config_key
* remove unused
* fix config get calls
* remove unused scheduler_options
* remove unused
* ResourceList.normalise
* start work to support conditional action based on resources
* change SchemaInput.accept_multiple to multiple
* add get_enum_by_name_or_val from matflow
* remove unused
* log EAR states in Jobscript.get_active_states
* log when running subprocess command with SGE/slurm
* move abort_file variable out of while loop
* move ts_fmt/ts_name_fmt out of creation_info
* use flat global lists for elements, iter, runs
* removed duplicate declaration of click options
* remove debug print
* add file_schema attribute to ConfigFile, add _dump_config
* initial refactor of app structure; load attrs dynamically
* remove unused module
* move api.py out of sub-package
* remove unused
* don't use Config private methods
* change RunTimeInfo.machine -> hostname to disambiguate from user-specified machine in config
* write default config file using \n line endings
* move cli.py to be consistent with matflow
* remove unused
* tidy task/element artifact dir names
* remove unused
* remove unused
* remove unused var
* remove unused functions and tests
* load config on demand if not loaded
* remove unused BaseApp property
* define ALL_STORE_FORMATS and DEFAULT_STORE_FORMAT
* define ElementID, IterationID, and EAR_ID
* separate out EAR initialisation
* remove unused metadata properties
* intial extraction of EAR initialisation
* start support for loops (JSON persistent store only)
* removed InputSourceMode
* split add_tassk_before_and_after into unit test
* remove duplicate core_classes
* Moved helper dependencies to poetry.group.helper.dependencies
* improve get_available_task_input_sources
* improve InputSource repr
* remove unused
* remove unused
* remove unused Task arguments for now
* remove unused
* remove unused method
* remove unused imports; sort
* Remove multiprocessing.freeze_support
* **config:** use ConfigFile._dump for all file dump ops
* **config:** use rich for Config._show

### ⚡ Performance Improvements

* speed up `Workflow.add_submission` via caching and batched IO
* add a `Submission` cache for EARs
* always use single-chunk arrays for numpy parameter data
* speed up list_jobscripts
* pre-load array data in jobscript metadata arrays
* use `PersistentStore.cache_ctx` within `get_EARs_from_IDs`
* count `Workflow._submissions` to get `num_submissions` if already assigned
* use `cached_load` in `Workflow.get_EARs_from_IDs`
* batch up `commit_loop_indices`
* add a cache to `WorkflowTask._get_merged_parameter_data`
* in combine_scripts, load all runs at start
* use cache in `generate_EAR_resource_map` and `_resolve_singular_jobscripts`
* add a config cache context manager
* add a dependencies cache to pre-compute dependencies during loop preparation
* batch up element retrieval in `get_elements_from_IDs`
* batch up `PersistentStore.update_param_source`
* add `num_EARS` to persistentstore cache
* batch up element retrieval in `Workflow.get_element_iterations_from_IDs`
* defer `initialise_EARs` in `add_iteration` and support passing iter_IDs to `initialise_EARs`

### ✨ Features

* support parsing JSON config values via the CLI option `--with-config`
* support updating workflow template data when making a workflow
* support persisting numpy RNGs
* add `rng_spawn_key` resource item
* support not generating the `python_env` env in `env_configure_python`
* support accessing secrets in environments
* support setting, getting, listing and deleting secrets
* add `ValueSequence/InputValue.random_seeds` class methods
* generate a workflow-level new default resource item `random_seed`
* support dot-delimited config overrides
* add `get_env_info`
* add `Environment.copy` method
* add `quiet` option to workflow submission/wait/cancel to prevent some printing
* flesh out environment management a bit
* store source files in which environments are defined
* option to replace existing environment
* move env utility functions from matflow
* add `purge`, `recache`, `install_cache` for builtin data/programs
* add `CompactProblemFormatter` for more user-friendly exceptions and warnings
* expose num_cores and num_threads as shell env vars
* change `TaskSchema.basic_info` and `info` to `info` and `full_info`, and make properties
* add `add/remove/save_env` and ability for downsteam apps to define custom env setups
* basic support for importing parameters
* support resolving and specifying import sources
* define an `Import` object to define importing parameters from other workflows
* more refined spec of cacheable data/programs, missing
* more refined spec of cacheable data/programs
* add program cli
* use external repo for demo data and builtin programs
* include ipywidgets in deps for rich in jupyter
* add `RunTimeInfo.is_apple_silicon` property
* add `CPU_arch` and `platform` to `RunTimeInfo`
* support app-defined parameter en/decoders
* support serialisig bytes in Zarr store
* generate an input value or sequence values from Numpy `loadtxt`
* support an optional default value for testing rules
* support referencing loop tasks by unique name
* support combining ValueSequence class methods with ParameterValue class methods
* change inp source default behaviour so outputs of further-away tasks take precedence over input of closer tasks if the input sources do not point to any local values
* add default config items for workflow `name_add_timestamp` and `name_use_dir`
* add option for workflow path to include nested dir for name
* add config item for default workflow path
* support external jinja templates
* lets try a C program instead
* support env specifiers in program paths
* support `Action.program(_path)` attribute for running a built-in or external executable
* initial support for Jinja templates
* more compact action-environment spec
* optional logarithmic spacing for latin hypercube sampling
* document the path to the YAML file if a parsing error is raised
* add `MultiPathSequence` to support sequences over multiple paths
* add methods to retrieve/print jobscript stdout/err files
* add `list_jobscript_jobscripts`
* add split_arrays utility func
* add list_jobscripts
* add `allow_failed_dependencies` option for better error handling
* add CLI to retrieve all scheduler job/process IDs of a workflow/submission
* add `resources.skip_downstream_on_failure` to prevent skipping
* add `raise_on_unset` bool arg to run methods that retrieve inputs/outputs
* add a status to `Workflow.cancel`
* add `ResourceSpec.resources_id` to provide a way to generate distinct jobscripts
* add `--add_submission` flag to (`demo-workflow`) `make`
* add `add-submission` to the workflow CLI
* support loops where data indices must be updated in downstream tasks that are members of other loops
* support loops where downstream tasks use loop output or iterable parameters
* allow specifying custom inputs etc to meta-tasks in the tasks list
* improve multi-block jobscript merging
* add meta-tasks
* add `Loop.termination_task` to choose where loops should terminate
* batch up saving parameter outputs and setting run starts/ends with `combine_scripts`
* initial attempt at `resources.combine_scripts`
* add `Action.requires_dir` to reduce number of created directories
* add resource `write_app_logs`
* by default combine jobscript stdout/err on non-windows, add resource option `combine_jobscript_std`
* use a separate dir for each jobscripts std stream files
* test
* exclude rechunk backups from zip by default, add option to include execute
* add rechunk CLI
* add `Workflow.rechunk` for zarr store type to reduce number of files
* only write command files if an equivalent file does not exist
* write command files to artifacts dir
* write action scripts on submission instead of at run time
* place run log and std-stream files in artifacts dir
* add `SkipReason` to run metadata
* use `--std-stream` in input file generators and output file parsers
* add `--std-stream` CLI option to redirect stdout/err and exceptions
* add `DeferredFileWriter` class
* partially implemented workflow structure viz in updated notebook (WIP)
* merge jobscripts in more scenarios
* implement jobscript blocks (WIP: PS only)
* allow setting jobscript parallelism for only direct/scheduled jobscripts
* add properties `Jobscript/Submission.is_scheduled`
* initial work for simplified jobscripts with zmq server
* add a `TimeIt` context manager
* print loop name in status when adding a loop
* add `input_sources` to `ElementPropagation`
* maintain input source `element_iter` order if `allow_coincident_task_input_sources` is `False`
* support user-specified `element_iters` in `InputSource` with `source_type="task"`
* support rules in `Command`
* add `seed` input when creating random a `ValueSequence`
* create a `ValueSequence` from a random sample of a uniform distribution a
* add `script_pass_env_spec` to Action
* support template-level `envrionments` and `env_presets` and add `template_components` scope to `WorkflowTemplate._from_data` for inline task schemas etc
* support defining environment presets in `TaskSchema`
* support `<<env:[SPECIFIER]>>` variables in action script paths
* use specifiers to distinguish multiple environments of the same name
* return workflow object from `make_and_submit_(demo_)workflow`
* add live status to make command
* add more Rich status to `show` command
* implement a `PersistentStore` cache and use during submission
* add `--status` submission option to (not) show the Rich live status during submission
* add `--cancel` submission option to help with testing/benchmarking
* support default values in workflow template string var substitution
* support default values in workflow template string vars
* support workflow template file/string variables with the `--var` CLI option
* add variable substitution to YAML/JSON strings in prep for WorkflowTemplate vars
* add `TimeIt` class to time function pathways
* support passing sub-parameters to `script_data_in`
* add `run_hostname` to EAR
* add config item show_command.use_letters
* allow setting nested config items whose root does not exist
* support passing rules to `InputFileGenerator`
* support directory demo data in addition to files
* add rules attribute to output file parsers
* add `include` option to `ValueSequence.from_rectangle` to optionally exclude edges
* add `get-active-jobscripts` CLI command
* option to pass all iterations to a script
* add `ValueSequence.from_rectangle` for points around a rectangular perimeter
* add `max_array_items` resource option
* add option to choose zarr store compressor
* substitute <<demo_data_file:FILE_NAME>> in various places
* add initial demo data files support
* add demo example data files and manifest
* add unzip
* support mixed formats in `Action.script_data_in/out`
* add `Workflow.reload`
* load workflow from local submission ID
* return Parameter objects that don't exist in ParameterList
* allow selecting a subset of tasks to submit
* allow output file parser with no output, for saving files only
* support specifying repeats as a single number
* provide default nesting order for upstream inputs
* support passing arbitrary paths in a <<script:>> pattern
* add rules to TaskSchema.info actions list
* add `Config.add_shell`
* support passing input values in a dict
* copy template file to artifacts dir
* add `App.configure_env` and CLI
* improve `TaskSchema._show_info`
* Adds script to configure and sync remotes
* add termination condition to Loop
* add scripts app data and first demo scripts
* add `sum()` and `join()` processing functions when formatting command line parameters
* support parsing shell stdout into different data types
* add `TaskSchema.parameter_class_modules` list to specify importable modules container `ParameterValue` classes
* support retrieving `ParameterValue` object properties with e.g. `Element.get`
* allow filtering input sources in the specified task
* use/expect `ElementFilter` in InputSource.where
* allow defining `ActionRule` with `Rule` args
* add as_json opt to get_known_submissions
* add ValueSequence.from_geometric_space and from_log_space
* add abort-run API/CLI
* add WorkflowTemplate.doc attribute
* add demo-workflow API/CLI
* add logging
* add --run-time-info option to CLI
* pass version to RunTimeInfo
* improve configuration feature
* add sentry tracing
* add python_version to run time info and Sentry tag
* JSONLike superclass
* support ChildObjectSpec within dict values
* initial pass of zarr integration
* add testing to API and CLI
* prep for tutorial
* support configuring SGE parallel environments and SLURM partitions
* add Config.add_scheduler and CLI
* defer resource validation until submit-time
* support setting/getting config items at dot-delimted paths
* start adding scheduler configuration
* add App.get_config_path and CLI to retrieve config path without loading config
* add optional _json_like_constructor method
* allow action rules on resources
* add GHA workflow to create a MatFlow PR with bumped hpcflow
* simplify ObjectList repr and add TaskSchema.info
* support task output labels
* initial support for SchemaInput labels for input parameter multiplicity
* initial support for ElementSet.repeats
* allow action-less schemas for defining inputs
* rough first implementation of groups
* support merging parameter class method parametrisations from sequences
* support running and compiling mtex scripts
* support non-python scripts in actions
* nonsense commit to allow version bump
* add show --legend option
* add path option to open workflow command
* add wait option to workflow submission
* check exit codes of and redirect stdout/err of JS app invocations
* submit direct jobscripts asynchronously
* add ts_fmt prop to Workflow
* improve support for keeping artifact files
* add scheduler options
* test-pre-python workflow to allow dispatch from dev branch
* add docs_import_conv to BaseApp
* add _validation attribute to Parameter to assign a valida Schema
* support sorting Parameter
* add App.get_parameter_task_schema_map func to map param types to task schemas
* support variables in config
* add RunTimeInfo.in_ipython
* config match run-time info with optional glob patterns
* dummy commit
* add template_components CLI and suppress runtimeinfo warning
* support invoking ParameterValue class methods via JSON-like input value
* support masked arrays in zarr
* support main script in action
* add Workflow.save_parameters
* add scripts_dir arg to App
* support IPG and OFPs in submission.
* add __iter__ to _ElementPrefixedParameter
* add simple EAR status printout
* specify submission dir for sge out/err logs
* specify submission dir for slurm out/err logs
* specify slurm out/err file names
* print number of jobscripts submitted
* add workflow submission/jobscript CLI
* add basic parameter getting to CLI
* add shell+OS version info to jobscript submission
* use artifacts path and get WSL submission working
* store creation_info (app/python version) in metadata
* add PersistentStoreFeatures class to be used on submission
* add resources property to Element
* support powershell submission
* add Shell classes
* allow specifying config invocation key
* add environment setup to JS app invocation func
* add machine (socket.hostname) to run-time info
* refine element propagation
* Update ubuntu runners for build docs
* add more Workflow/Template creation class methods and reflect changes in CLI/API
* add Workflow(Template).from_JSON_file/string and WorkflowTemplate.from_file
* allow specifying template components in the template file; fix [#373](https://github.com/hpcflow/hpcflow/issues/373)
* add Workflow.from_YAML_string
* add initial workflow creation CLI
* enable jobscript execution
* support simple loops in submission
* initial implementation of Workflow.submit()
* support template-level resources
* add WorkflowLoop.add_iteration
* add Element.get_dependent_elements_recursively
* flesh out/validate Loop object
* track index of original input source for each element input
* initial Workflow.resolve_jobscripts method
* add set_EAR_start/end methods to Workflow
* add metadata to EARs
* in initialise_EARs, return indicies of iterations for which EARs were initialised
* add raise_on_unset bool arg to _get_merged_parameter_data
* store element meta-data in zarr array
* added docstrings for add_task before and after
* allow passing input files (fix [#345](https://github.com/hpcflow/hpcflow/issues/345)); also add rules to actions
* add Element.test_rule to test a Rule on an element's data
* defined add_task_after and add_task_before, with test
* example notebook
* add notebook to look at element dependency viz
* propagate new elements to downstream tasks
* Adds app name to --version option to cli help.
* add Workflow.copy method
* add sourceable_elements option to ElementSet
* track sequence indices for each element
* track element set for each element
* support passing a base element to add_elements
* support passing already-bound inputs, resources and sequences to add_elements
* track input sources for each new element
* add_elements
* raise on missing inputs
* move clear_helper to API
* add WorkflowMonitor.on_modified event to log
* more helper functions + use PollingObserver to work on networked file systems
* add watchdog to helper
* add timeout option to helper
* add clear command to helper CLI
* add pid command to helper CLI
* initial server implementation
* update SchemaInput repr
* expose make/submit-workflow to CLI
* add Workflow.submit for local serial execution
* add demo-software CLI
* support sourcing labelled inputs from non-labelled upstream tasks
* validate inputs and sequence paths
* change package name temporarily
* **CLI:** allow passing on arbitrary pytest arguments to test CLI
* **config:** add ConfigFile.update_invocation
* **config:** add `hpcflow config open` as an alias for `hpcflow open config`
* **config:** add ability to disable temporarily config callbacks
* **config:** add import_from_file
* **config:** add `unset_callbacks`
* **config:** allow list of match values
* **config:** add reset config
* **config:** use DEFAULT_LOGIN_NODE_MATCH for proper-schedulers to set a reasonable hostname match
* **config:** add rename_config_key
* **config:** add make_new arg to Config.import_from_file
* **config:** add Config.init for easy importing of 'known configs'
* **gha:** Add pyinstaller onedir to release
* **schedulers:** add SGE.get_login_nodes and CLI

### 🐛 Bug Fixes

* another typo
* another typo
* misspelt word
* missing space
* function `get_run_directories` where element/iter directory depths are > 1
* correct loop indices in list jobscript methods
* type checking
* merging independent jobscripts
* type checking properly
* type checking
* consistent submission options through the API
* add some missing env vars in WSLBash shell
* fix typecheck
* add back SDK docs, which were removed inadvertently in [#862](https://github.com/hpcflow/hpcflow/issues/862) - again
* add back SDK docs, which were removed inadvertently in [#862](https://github.com/hpcflow/hpcflow/issues/862)
* typo
* type checking
* add missing env vars to run execution
* use utf-8 encoding in `DeferredFileWriter`
* only log if logger
* respect config overrides in `modifiable_config` fixture
* use env set in Submission object if available in `EAR.get_environment`
* set random seed env var when combine_scripts=True
* type checking
* missing quiet arg to cancel method
* type check
* check on `resources.num_threads` in `SlurmPosix.process_resources`
* round-trip modifying of env files
* less than method of `Environment`
* load_template_components when an env has no specifiers
* status bool in `make_and_submit_demo_workflow`
* type check
* more efficient caching when via a GitHub repo
* docstring typo (to test release workflow)
* referenced github-support branch in build-exes
* unintentionally committed test file
* add stderr to WindowsPowershell.get_version_info subprocess call
* try debug on linux docker
* catch `psutil.NoSuchProcess` in `DirectScheduler.__kill_processes`
* tests some more
* tests
* env spec test
* object list deepcopy
* method `DotAccessObjectList.__deepcopy__`
* explicit test root dir
* RunTests protocol call method
* default value of `shared_data` in from_json_like
* copy builtin template components; they might be mutated!
* missing `quiet`
* add missing `flush` method to `DeferredFileWriter`, which caused problems with understanding unrelated AttributeErrors
* syntax
* better formatting in `show_env`
* type check
* use consistent newlines in `write_YAML_file` and `write_JSON_file`
* add `is_built_in` specifiers to built-in envs
* some integration tests on Windows from Pyinstaller built executable
* skip test of data caching that can cause rate-limiting
* pytest duplicated addoptions on Windows Pyinstaller one-file build
* pytest test collection for Pyinstaller onefile builds; fix [#854](https://github.com/hpcflow/hpcflow/issues/854)
* revert to main branch in github-support for test workflow
* set programs executable on mac
* type check
* set executable bits when installing program cache
* renamed func
* unrequired warning
* type check
* isinstance check
* type check
* another test
* test
* type check
* script_pass_workflow hack
* list_jobscripts cast to int
* remove echo
* type check
* update default python env
* default num threads to 1
* hide hidden parameters in e.g. `ElementOutputs`
* filter import source element iters by latest-non-skipped only
* group show actions by iteration
* formatting in taskschema info; allow hidden parameters that will not show up in info
* show legend
* improve TaskSchemaList repr in notebooks
* improve TaskSchema repr
* remove an annoying error log
* issue where multiple task input sources where disregarded
* bug in previous commit where we stopped decoding primitives
* parameter decode ordering
* formatting in `_ElementPrefixedParameter.__repr__`
* raise when no runs to submit, fix [#822](https://github.com/hpcflow/hpcflow/issues/822)
* casting a numpy integer to allow getitem in elements list
* incremeting an index at the correct place
* set abort exit code!
* use glob patterns in set executable
* remove_env
* raise so the error is not hidden!
* type check
* pass tmp_path in a test
* allow setting multiple files to executables from a cacheable program key
* cache_file for remote non-zip program
* program integration tests
* test and typecheck
* verify directories exist in `set_callback_paths`
* set exit code when program does not exist
* update open and clear cache CLIs
* remove unused `App.programs_dir`
* skip macos program tests as well
* skip offending macos tests entirely
* pyinstaller hook; remove unused
* remove prints
* chmod
* set executable bit when caching programs on posix
* type check
* add missing mac arm64 test program in manifest
* generate an intel Mac test program aswell
* correct repo
* pip install command
* update default config dir to `~/.hpcflow`
* getting latest version of hpcflow
* test not using tmp_path
* remove a print
* type check
* encode masked array fill values
* process demo data paths in `ValuesMixin` classmethods
* ensure extra encoders/decoders in JSON store
* locating invocation script when in conda
* config init command for remote files
* allow matching environments without specifiers
* reset the cache when entering the context manager!
* bugs
* rotating log file, needs a `backupCount`!
* set SDK logger default to ERROR; set app logger to min level of its handlers
* types
* include sub-param when there is a label in `split_param_label`
* accept input value paths in `ElementSet.__decode_inputs`
* typing
* more multi-label fixes
* types
* input types for IFGs/OFPs when inputs have multiple labels
* typing
* waiting on WSL jobscripts
* typing
* backwards compat missing from PR [#874](https://github.com/hpcflow/hpcflow/issues/874)
* CLI
* typing
* typing
* add user name, ORCID, affiliations to creation info from config
* missing jinja templates from built exes
* typing for real
* typing
* has_main_script_or_program for non-expanded
* test
* test
* typing
* jinja template rendering, exit codes
* another Click fix
* get-invoc-cmd due to Click change in 8.2.0
* add jinja dep
* use same step to test for all
* try to fix permission error
* permissions?
* use intel macos runner for now, and run linux build on RockyLinux image
* a program test for real
* a program test
* update executable bit for macos/linux test programs
* cannot use nested f-strings yet
* program test for linux/macos
* add compiled hello world test programs
* only upload executables
* Windows upload
* Windows upload
* remove gcc install, might already be there
* upload artifacts
* typing for mypy 1.17.0
* variables
* add missing `environments` arg to `Workflow.from_template_data`
* typing
* inconsistency in run IDs array datatype that led to show failure
* typing
* tests
* commands file hash now includes environment specification
* when an OFP uses multiple files matching a regex pattern
* typing
* corrected unit test for hypercube sampling
* typing
* typing
* array chunks too big for blosc encoder
* corner case of saving an empty numpy array
* try to fix tests
* make (demo) workflow return `isinstance` assertions
* refactor some enums to placate mypy 1.16
* proper bounds and sample dimensions
* tests
* support nested use of `PersistentStore.cache_ctx`
* add missing import in demo CLI`
* misleading status in `Workflow.from_template`
* do not attempt search for regex-defined input files when passing to IFG
* correct exception arguments
* accept unique task name in string format of (task) input sources
* typo
* move `from __future__` statements to top of generated combined python script
* update dependabot to ignore zarr updates
* remove hard-coded python version in black pre-commit hook
* deprecation warning!
* failing test
* deprecation logic
* bump fsspec to latest
* do not trigger testing on PR edit event
* some spelling/typos
* type checking
* failing test
* typo in a type
* improve some exception messages
* use py3.13 in doc-build
* missing `open` in sphinx conf.py
* add type ignore to avoid mypy bug
* more version refinements
* try some version refinements
* indent error in `show` introduced in refactor/jobscript PR
* bump pyinstaller
* add missing `--set-upstream` on push
* create downstream bump branch in GHAs workflow if required
* add missing test workflow file
* variable substitution
* sync upstream shared docs and GHAs workflows
* docs by adding myst-nb
* sync upstream shared docs and GHAs workflows
* sync upstream shared docs and GHAs workflows
* some spelling
* pyinstaller build
* type checking
* tests
* list-(task-)jobscripts
* CLI
* failing API funcs
* type checking
* cache dependencies
* bash jobscript template
* add missing exception handling for accessing psutil process attributes
* only generate one jobscript funcs file per unique shell
* add missing `width` argument to `Submission.list_jobscripts`
* failing tests on posix
* test `test_combine_jobscript_std_true`
* pass status on to cancel in `Workflow.submit`
* using the wrong cache
* update black pre-commit hook to use same line length as in pyproject.toml
* JSON store: `_set_run_dirs` and `_get_dirs_arr`
* `get_parameter_sources` when duplicate IDs passed
* always return array from `get_jobscript_block_task_actions_array` and `get_jobscript_block_run_ID_array`
* missing import
* try to fix units
* backwards compat for reading workflows with 1D runs metadata arrays
* catch `ZombieProcess`
* WSL test
* remove more sleeps from test_main_script to see what happens on GHA
* remove sleeps from test_main_script to see what happens on GHA
* missing `reason` in `pytest.mark.skipif`
* try to identify integration tests that are hanging on Windows GHAs
* ignore failing tests on py 3.8
* issue with loading zipped workflow metadata group
* fix version of zarr
* exclude `skip_downstream_on_failure` from jobscript hash
* new tests on bash
* typo
* chained task-input type dependencies
* add missing script
* support script in/output files (json, hdf5) when `combine_scripts==True`
* tests
* correct a type
* saving outputs from previous element when current element failed with `combine_scripts==True`
* cast stdout to integers in `make_schemas`
* expose cancel status opt to CLI
* status default value in `Workflow.cancel`
* increase width of SLURMs squeue job IDs list to minimise chance of truncated output
* further fix in `compose_combined_script`
* attempt fix of generated code in `compose_combined_script`
* more info logs in to help debug
* more logs in `compose_combined_script`
* temp increase info logs in `compose_combined_script`
* separate tmp timing files in `compose_combined_script`
* context manager that disables callbacks
* add missing exception class
* issues with submitting workflows with many jobscripts
* ensure `bool(PendingChanges.add_template_components)` remains `False` when it should!
* maintain a defaultdict for `PendingChanges.add_elem_iters_EAR_IDs`
* correct logic for sge_parallel_env with 1 core
* make jobscript cancel print output less verbose
* script_data_in/out in expanded actions
* format of `script_data_in/out` in expanded actions
* do not attempt to save input/output files on skipped runs
* `.items()` call
* `shorten_list_str` for non-list input
* make some persistence logs more readable by truncating long lists
* missing GHA updates!
* fix release workflow
* try to fix compression of centos pyinstaller directory build
* sync again with hpcflow-shared-docs
* sync with hpcflow-shared-docs
* sync with python-release-workflow repo
* release workflow pyinstaller build on CentOS
* pyinstaller build on CentOS
* fix pytest call in centos integration tests
* fix pytest call in centos integration tests
* run centOS integration tests in a docker run step rather than using a job `container`
* run centOS unit tests in a docker run step rather than using a job `container`
* use $LASTEXITCODE as exit code on Powershell actions
* `combine_scripts=False` and `None` should have the same jobscript hash contribution
* commit of loop `num_added_iterations` when inner loops have one iteration
* updating of task-input-type input sources when adding iterations
* bump ruamel.yaml
* more loop downstream-source-update fixes
* validation of loops where `NotImplementedError` should be raised - include all output params
* improve make_schemas to support arbitrary number of outputs
* validating available meta-task schema names!
* add missing exception
* validate schema name in meta-task custom parametrisation
* tests
* replace hardcoded HPCFLOW with app name
* support dumping element groups to HDF5
* recursive dependents in `ObjectCache`
* nested-loop source_iter_loop_idx in `add_iteration` when loop tasks are different
* double-quote "--" in save-parameter command construction to make it work!
* allow passing negative numbers in save-parameter CLI command values
* skip runs where necessary in combined script jobscript
* replace call to non-existent method
* combine_scripts script generator
* undo simplification
* remove a print
* try another fix for combine_scripts for schedulers
* combine_scripts for schedulers
* missing dollar sign in Bash shell
* add missing variable assignment
* fix dir_diff test
* combine_scripts set_EAR_start call
* get_run_directories
* correctly identify repeats key in _get_relevant_data
* add `requires_dir=True` to a fix a test
* set `Action.requires_dir` to True if the action has input file generators or output parsers
* tests
* shell env var test
* tests where jobscript std is combined
* add missing `Workflow` methods from develop merge
* fix updating log_file_path and log_file_level
* update GHA workflows
* centos GHAs - build exes
* centos GHAs
* set `status=False` in test Jupyter notebook to fix recursion error
* tests
* evaluation of command rules for resource paths
* passing extra argument to `compose_commands`
* bug in `_show` introduced by recent change to `Submission.get_active_jobscripts`
* move run CD back outside of skip check block
* incorrect pytest skipip use
* skip test_run_abort on mac
* bug in `Workflow.get_running_runs` and so `Workflow.abort_run`
* try another temporary fix for CentOS container actions
* try temporary fix for CentOS container actions
* test non_snippet_script
* remove environments from `ElementResources.get_jobscript_hash`
* missing `newline` arg on earlier Pythons `Path.write_text`
* remove unrequired `export` in `Bash.JS_HEADER`
* update Bash shell
* test temporary workaround for excessive metadata reads in loop workflows (WIP)
* skip check in `execute_run`
* failing tests on Py 3.8,3.9 due to Python bug
* need a `defauldict` in `_set_environments`
* add back removed code in `_set_environments` with a comment!
* do not use standard stream redirecet for python script invocation
* use standard stream file in script-type actions
* remove unrequired `ctx.exit()` in CLI
* downgrade zarr to fix issues with object array retrieval
* stop zmq server if exception raised in `execute_run`
* encode directory snapshot data as strings; fix [#692](https://github.com/hpcflow/hpcflow/issues/692)
* sorting `JobscriptElementState`s in `_show`
* using new dependency keys correctly in `Jobscript.submit`
* submission dependency check
* provide absolute path to js funcs file (works with schedulers)
* use blocks in `compose_jobscript` for scheduled
* shell array get item in bash jobscript
* shell variable capitalisation when expanding actions
* add missing `asyncio.to_thread` for Python 3.8 compat
* JSON store typo
* integration tests
* bash jobscripts
* workflow dep
* type annotations in `ObjectCache`
* show config dir metadata on ConfigValidationError
* rename `DependencyCache` to `ObjectCache` and parametrise what is cached
* remove debugging prints
* sourcing iterated inputs from the latest parent loop iteration
* restrict Zarr version to workaround [#680](https://github.com/hpcflow/hpcflow/issues/680)
* multi-level nested loops
* nested loops, and raise on some scenarios we cannot yet support
* raise on missing element group
* iteration loop_idx for nested loops
* fix failing MacOS GHA test by marking as expected to fail
* missing endraw again
* missing endraw
* missing arg in `rate_limit_safe_url_to_fs`
* apply pytest args option to build-exe workflow tests
* apply pytest args option to all tests
* allow passing pytest args in GHA unit tests
* try to use GITHUB_TOKEN to auth in `url_to_fs` when running tests
* add a retry loop on calling `fsspec`s `url_to_fs` function in demo-data-related methods
* consider non-local inputs as `task_source_type="input"` sources; fix [#671](https://github.com/hpcflow/hpcflow/issues/671)
* make loop termination command check conditional on any loops existing in the workflow
* add a download-artifact[@v3](https://github.com/v3) step in release-github-PyPI to grab CentOS (docker) built executable which cannot use upload-artifact[@v4](https://github.com/v4)
* revert upload/download-artifact updates in CentOS (docker) job in build-exes
* revert upload/download-artifact updates in CentOS (docker) job in release
* partially revert GHA version updates to fix running in old-GLIBC container
* fix macos runner to macos-13 to workaround macos-latest issues in [#657](https://github.com/hpcflow/hpcflow/issues/657)
* validate `nesting_order` paths
* support sourcing inputs from sub-parameter sequences in multiple element sets in the upstream task
* raise on no coincident input sources from the same task
* add `allow_non_coincident_task_sources` to `Task`
* raise on unavailable user-specified input source
* for sub-parameters that appear in multiple element sets of the same ask, fix `Task.provides_parameters`
* get_info_html when multiple envs are present
* use workflow template validation schema
* Task._merge_envs for sequences on `env_preset`
* func `ElementResources.get_jobscript_hash` incorrect hashing of `scheduler_args["options"]`
* consider not-yet-set submission start/end times in `_get_known_submissions`
* cache submission start and end times in known-submissions file
* add missing path arg in a test
* properly catch `KeyboardInterrupt` in `show` command
* treat `InputFileGenerator` and `OutputFileParser` script snippets similarly to standard actions scripts
* increase sleep time in main script tests to decrease chance of GHA ubuntu failures
* try to temporarily fix occassional GHA failure on Ubuntu with recent Pythons
* try to temporarily fix occassional GHA failure on Ubuntu with recent Pythons
* batch up `commit_EAR_submission_indices`
* optimise `Submission.get_{start,end}_time`
* use persistent store cache in `_get_known_submissions`
* add more `TimeIt` decorators
* add more `TimeIt` decorators
* add more `TimeIt` decorators
* missing import
* missing association of new class to App object
* streamline run dir snapshot data stored in EAR data
* add `PersistentStore.param_sources_cache` and `parameter_cache`
* optimise `ElementIteration.get_parameter_sources` to call `Workflow.get_parameter_sources` once
* tests
* add more `TimeIt` decorators
* add some more `TimeIt.decorator`s
* add some more `TimeIt.decorator`s
* batch up IO in `ZarrPersistentStore._append_parameters` and do not write empty chunks in parameter data base array
* batch up `PendingChanges.commit_parameters` and `commit_param_sources`
* variable substitution various
* dummy commit to allow release re-run
* try to fix upload of benchmarks zip artifact
* try to fix upload of benchmarks zip artifact
* actually remove 1M elements from benchmark test, takes too long currently
* remove 1M elements from benchmark test, takes too long currently
* GHA name uploaded artifact at end
* GHA add more options to benchmark
* GHA add python vers as option to benchmark
* GHA update cache vers
* TimeIt and GHA
* benchmark GHA command
* benchmark GHA command
* use a dict for scheduler `options` and merge options from the config
* fix Python 3.12 support; requires explicit numpy dep
* add missing newline
* try to fix cancel bug [#572](https://github.com/hpcflow/hpcflow/issues/572)
* move profiling to tips and tricks page
* missing new line
* failing tests
* fix `get_active_jobscripts` for SLURM when using `max_array_items`; fix [#598](https://github.com/hpcflow/hpcflow/issues/598)
* do not filter env executable instances on parallel_mode for now
* fix `add_iteration` with condition action where condition is not met
* format of `Jobscript.task_elements`
* remove unrequired show config item
* update show command iconography to be more accessible; fix [#560](https://github.com/hpcflow/hpcflow/issues/560)
* bug introduced in previous commit
* check for matching env executable instance on submit and fix [#574](https://github.com/hpcflow/hpcflow/issues/574)
* simplify `user_runtime_path` and fix [#581](https://github.com/hpcflow/hpcflow/issues/581)
* zip and unzip
* use click -- separator to allow for negative exit codes
* quote exit code in case it is negative
* process demo-data files in `InputFile` path
* logical error in `Task.get_available_task_input_sources`
* default task index, new task variable name and pass.
* failing tests
* fix `._values_from_rectangle` defaults
* build-exes when only build dirs
* add more debug logs again
* build-exes test config
* add more debug logs
* try adding a retry wrapper
* add a debug log
* parsing of job ID from SLURM squeue
* fix `Jobscript.get_active_states` for non-job-array scheduled jobscripts
* fix `Submission._set_run_abort`
* remove some test warnings
* expose workflow unzip on CLI
* actually create alternative runtime directory!
* groups in loops
* fix failing tests
* add local sub-parameters to new iterations
* direct jobscript dependencies; need to commit process ID after each submission
* add loop iteration when a param is sourced from an upstream non-loop task
* object and sub-data retrieval
* get group data that requires merge
* correct `Task.get_input_statuses`
* add `cast_indices=True` in `_get_merged_parameter_data`
* use username rather than user ID in default `alternative_runtime_dir`
* provide a configurable alternative runtime directory for non-standard Linux configurations
* make_vers_switcher invocation
* demo data github url sha
* build-exes
* cli command invocation
* set github demo data dir to latest SHA when testing frozen apps in build-exes
* tests
* demo-data cache via GitHub filesystems in frozen app
* fix `ParametersList.__getattr__`
* remove temp hardcoded SHA in `BaseApp._get_demo_data_file_source_path`
* try fix [#534](https://github.com/hpcflow/hpcflow/issues/534)
* pyinstaller data
* skip test_run_abort for now on all platforms; too slow
* integration test conditions
* method `BaseApp._run_tests` on Python 3.8
* change pytest invocation method to allow custom args
* sync changes in GHAs
* add __init__.py to demo data dir
* reload template components in `new_null_config` fixture
* try fix test_demo_data
* fix `SchemaInput.from_json_like`
* InputValue repr
* do not package demo data files
* skip script tests if frozen for now
* add `Action.script_data_files_use_opt`, `Action.save_files`, and `Action.clean_up`
* do not pass CLI option strings for IFGs and OFPs
* add python_env
* get_input_values for single-labelled schema input
* allow passing labelled Task inputs via a dict
* failing tests
* resolve environments at submit-time; fix [#524](https://github.com/hpcflow/hpcflow/issues/524)
* replaced head_ref with ref_name to prevent fail if branch is deleted
* test_direct_sub schemas to schema
* in show, list inactive before unloadable/deleted submissions
* known_subs_file_path should be in user_data_hostname_dir
* only merge template-level resources on initial template creation
* handle exception when getting active jobscripts in show
* update template-component-loading logic to fix tests
* missing arg to `get_enum_by_name_or_val` in `ElementResources`
* incorrect shell vars return from `EAR.compose_command`
* iter method of `Elements` and `Parameters`
* do not create non-existent hyperlink in `TaskSchema._show_info`; fix [#520](https://github.com/hpcflow/hpcflow/issues/520)
* copy template-level resources on workflow creation; fix [#461](https://github.com/hpcflow/hpcflow/issues/461)
* allow using parameter types that are not pre-defined; finish fix (with previous) [#518](https://github.com/hpcflow/hpcflow/issues/518)
* check app data for parameter type in `SchemaInput`
* IFGs/OFPs when spaces in workflow path
* use MAMBA_EXE first in configure_env
* failing tests
* test
* submit return indices is now optional - missing change
* submit return indices is now optional
* sequence nesting for combining nesting and then parallel-merging
* change `schemas` arg in `Task` to singular `schema`, but store internally as a list
* "path: resources.os_name"
* add a test skip on macos due to failures that require investigation
* `SchemaInput.default_value` property
* do not load task schemas when loading app envs
* test-hpcflow in downstream apps
* allow None value in `InputValue._check_dict_value_if_object`
* add missing quote
* test
* regex pattern in `Action.get_command_input_types`
* previously added comments about importlib.resources
* previously added comments about importlib.resources
* tests for multiple OSes
* improve retrieval of group data when data is unset
* get_merged_parameter_data for a group of PV objects
* add missing sorted
* refine default behaviour if a sub-parameter and root parameter are available as upstream task sources
* do not check dict `InputValue.value` if sub-parameter
* use conditional actions in test failing on posix
* add missing import
* invoc tests
* fix [#501](https://github.com/hpcflow/hpcflow/issues/501)
* fix [#500](https://github.com/hpcflow/hpcflow/issues/500)
* add double quotes to path args in bash jobscripts to support spaces
* process spaces in invocation command executable fix [#498](https://github.com/hpcflow/hpcflow/issues/498)
* NullScheduler.is_num_cores_supported for unspecified max and step
* App.show always reports submissions as inactive
* add_to_known option in Workflow.submit [#483](https://github.com/hpcflow/hpcflow/issues/483)
* try fix [#490](https://github.com/hpcflow/hpcflow/issues/490)
* print scheduler submission stderr
* SGEPosix.process_resources
* Config.init path arg if local
* test_run_abort when slow
* overriding log file from CLI
* reset config test
* try demo workflow file output in docs
* demo workflow file output in docs
* add missing CSS
* BaseApp._load_all_demo_workflows for sphinx config
* App logger reference
* do not use a default template_format (yaml/json)
* better config
* do not show test-hpcflow CLI command in hpcflow app
* remove option for matflow
* test config CLI
* add pyinstaller hidden imports
* default config
* update config valida schema
* more config fixes
* actions workflow
* to_json_like round trip test with parent ref
* failing tests
* init ConfigFile before Config, allowing multiple Configs for the same file
* more unit tests
* scripts
* GHA git perms
* retrieval of Task inputs once workflow-bound
* init of InputValue with array value
* scoping issue when adding multiple API methods to the BaseApp
* invoke tests from non-frozen
* use dot-delimited string for Element.get() path arg
* add _validate_parameter_path to ValueSequence
* sequence path cannot start with output!
* set unsourced inputs
* callback_scheduler_set_up
* add config callback_scheduler_set_up
* SGE.get_login_nodes newline
* Element.get with no path arg
* element resolution of downstream tasks
* EnvironmentList.get when no specifiers
* Change onefolder to onedir in makefiles
* remove unused import (tkinter)
* Jobscript.is_array for direct scheduler; maybe affects [#459](https://github.com/hpcflow/hpcflow/issues/459) but not sure how
* catch any Workflow._submit exception to fix [#460](https://github.com/hpcflow/hpcflow/issues/460)
* Change onefolder to onefir in makefiles
* Fix typo in pyinstaller/make.sh
* Fix typo in build-exes template & workflow
* Correct typo in build-exes workflow
* Correct typos in make script
* Fix incorrect folder for pyinst onefolder
* ValueSequence repr
* try and test fix for [#467](https://github.com/hpcflow/hpcflow/issues/467)
* always use importlib.resources method for running tests; otherwise we couldn't pass custom CLI options to pytest
* InputFile
* add missing WorkflowTask.dir_path prop
* quote script paths
* ValueSequence cls methods
* Fix typo in release workflow template
* Remove erroneously updated changelog.
* Remove erroneously updated changelog.
* helper invocation on frozen
* App._load_scripts for frozen app
* merge branch 'aplowman/develop' into feat/server
* Correct erroneous version number.
* Correct typo in Version check (win, folder).
* Correct typo in Version check (win, folder).
* Remove .zip from onedir filenames
* missing f-string
* Correct typo in release build windows, file
* Correct typo in linux onedir upload name
* delete watch file in stop_helper
* helper watch-list if not running
* Fix name of release_testing wf.
* py37 fstring incompat
* another py37 f-string
* onedir output now linked correctly
* refactor RunTimeInfo to not use sys.argv on init; fix [#462](https://github.com/hpcflow/hpcflow/issues/462)
* add set-callback on config item log_console_level to update the handler
* remove AppLog file handlers on reload_config
* improve ConfigItemCallbackError UX
* bump valida (one valida bug) and fix config validation schema (workaround for another valida bug)
* SlurmPosix.format_options
* SlurmPosix.process_resources typo
* ElementResource.SLURM_is_parallel
* Make capitalisation consistent.
* Make capitalisation consistent.
* Update wf
* BaseApp.shared_data_from_json_like to not use app_data
* no need to specify 'name' in schema objective YAML
* allow passing SchemaInput to TaskSchema outputs arg
* local values take precedence over other sources
* use base slurm image
* test-scheduler try
* test-scheduler try
* print stderr in Scheduler.get_version_info
* test-scheduler try
* test-scheduler try
* pytest run via python -m does not detect custom option, so change to use hpcflow script
* use slurm docker root image tag
* tests
* updated config_schema.yaml
* utils.set_in_container
* set scheduler to 'direct' if not set in ResourceSpec
* another downstream app hpcflow-test fix
* downstream app test-hpcflow failure; fix https://github.com/hpcflow/matflow-new/issues/89
* set RunTimeInfo.in_pytest in conftest.py
* track input sources for sub-parameters
* combining upstream parameter with locally defined sub-parameter
* decorator order matters for staticmethods!
* passing existing persistent ResourceSpec objects into new workflows/tasks
* merge workflow template resources into element set resources on WorkflowTemplate init
* Workflow.get_all_parameter_data for falsey parameter data
* disallow ResourceList with multiple identical scopes
* ResourceSpec string scope arg
* test_in_pytest when frozen
* skip failing test on non-windows for now
* RunTimeInfo.get_invocation_command within pytest running; fixes [#447](https://github.com/hpcflow/hpcflow/issues/447)
* new GHA workflow
* new GHA workflow
* new GHA workflow
* new GHA workflow
* docs build
* make ElementInputs parameter accessible when they have multiple labels
* set_EAR_end - commit to store at the end so it won't record success on some python failure
* tests that use make_schemas where a default value should not be set
* distinguish SchemaInput default value of None from un-specified
* ValueSequence.values when object parameter is not yet store-committed
* Workflow.batch_update when no pending changes
* sort input_data_idx in _make_new_elements_persistent to ensure correct element data retrieval
* WorkflowTask._get_merged_parameter_data where ParameterValue exists but no class method specified
* get_parameter_data if data is specified falsey
* Python version upper bound
* if parameter value is not a dict, don't try to init a ParameterValue class
* failing tests
* add missing func back _resolve_input_source_task_reference
* cast SchemaInput propagation_mode if a string
* add executable arg to Command to allow more control in command formatting
* DirectScheduler.wait_for_jobscripts
* remove TODO
* Slurm get_job_state_info log instead of print; add TODO
* SGE get_job_statuses when no stdout
* correctly raise error in _resolve_workflow_reference if not ID nor path
* sorting of inactive non-deleted submissions in get_known_submissions
* Slurm cancel_jobs command; no --me
* EARStatus check in generate_EAR_resource_map
* EARStatus enum
* App.show table EAR status colours
* only check JS parallelism on Submission.submit, so we can load zip workflows
* EARStatus enum sharing the same value
* SGE qstat wrong user switch; -U doesn't show pending
* cancel_jobs arg name in SGE/slurm
* consistent use of user data dir
* use machine rather than hostname in userdatadir
* jobscript path in scheduler submit command
* use specified number of cores
* select the correct executable instance
* loosened upper bound for python version in pyproject.toml
* updates lock file to match python version
* .bak file not found in windows,
* makes sed command work with both GNU and BSD/macOS Sed
* Edits python version upper bound to allow 3.12-dev test
* don't mutate creation_info
* set jobscript os/shell/scheduler persistently at submit time
* ResourceSpec repr
* lower-case shell/os_name in ResourceSpec init
* method _append_submission_attempts
* resource sequences
* log file path in sources
* ValueSequence path validation; do not modify path
* jobscript hash
* get jobscript hash
* do not submit with array dep for single element dependencies
* SGE stdout job ID parsing for job arrays
* changed store.features to _features
* Multiline output
* Multiline output
* update pyinstaller to prevent error "pyimod02_importers is NULL!"
* update pyinstaller to prevent errowr "pyimod02_importers is NULL!"
* Deprecation warnings - Multiline outputs
* multiline output with GITHUB_OUTPUT method
* deprecation warnings & GHA python version bump
* bumped python version in GHA environment variables.
* replaced deprecated set-output
* remove failing test due to recent change
* check_valid_py_identifier does not lower-case; improve docstring; add sphinx docs; add tests
* check_valid_py_identifier in Loop init
* check for bad DotAccessObjectList access attr name and tidy check_valid_py_identifier docstring
* numpy DeprecationWarning
* invalid escape sequence
* revert "fix: see if removing line-cont. backslash fixes invalid escape seq."
* see if removing line-cont. backslash fixes invalid escape seq.
* try to remove invalid escape sequence warning in config
* importlib.resources deprecation warnings on 3.11
* load_config warnings in tests
* command --hpcflow-version
* add hidden import to pyinstaller
* get_events_of_type now considers unsaved events
* pip install dist name
* ElementPrefixedParameter app access attr
* InputFileGenerate/OutputFileParser.compose_source
* Submission must be an app class as well - parent ref in jobscript
* more fixes to support the downstream app
* fixes to support the downstream app
* ParameterValue subclass check
* Task.insert_ID is now unique!
* WorkflowTemplate._from_data ensure an element set: include all task arguments
* fix getting correct group index when from a task input
* logging; fix [#307](https://github.com/hpcflow/hpcflow/issues/307)
* RunTimeInfo repr
* tests
* update pyi make files
* update _DummyPersistentWorkflow so it can retrieve data indicies
* run time info should use package name when in ipython
* Zarr store _encode_numpy_array
* EAR.get_resources to include template-level if not in EAR-level
* distinguish app name from package name
* use zero-indexed JS_elem_idx in bash
* change default config dir so it does not conflict with old install
* name command files by action index
* repair poetry.lock
* missing [[package]] in poetry.lock
* tests
* return from make_and_submit_workflow
* get_OS_info_POSIX on linux
* js-parallelism cli option
* check if store type support jobscript parallelism
* check if store type support EAR parallelism
* don't modify run_time_info invocation command!
* is_array should be False when no scheduler
* remove debug prints
* split JSONPersistentStore over three JSON files to support schedulers
* shebang in jobscripts
* cannot use Literal type in py3.7/8
* remove debug prints
* get_invocation_command when in ipython/jupyter; fix [#374](https://github.com/hpcflow/hpcflow/issues/374)
* json persistent store is_modified_check should not check non-metadata
* compose_jobscript env_setup
* define a bash function for app invocation
* jobscript naming for SGE (no numbers at start)
* Submission._raise_failure exception message
* SGE get_version_info
* make SGE cwd_switch arg optional
* partially fix example.ipynb, add_elements won't work until feat/submission is merged
* WorkflowTask._add_elements should pass on propagate_to
* exception message
* PersistentStore get_submissions to cast str keys in dict
* Correct typo in Configure Poetry in release
* be explicit about API methods to add to App
* Loop_.json_like_constructor for reading from YAML file
* get_submissions mutates zarr metadata
* EAR CLI click args
* still incorrect save-parameter command in write_commands
* incorrect save-parameter command in write_commands
* missing newline in compose_commands
* bug another in Workflow.write_commands
* bug in Workflow.write_commands
* jobscript submit time record bugs
* get_EARs_from_IDs bad args
* case of args in CLI
* expand aliases in bash jobscripts
* CLI submit return code
* func args in parse_submission_output
* parse_submission_output in slurm
* None check
* resolve Workflow path
* add submit command to JobscriptSubmissionFailure
* not None checks
* jobscript version info
* bash string comparison
* accept store in make CLI
* pass is_array to Scheduler.format_options
* use resources from zeroth iteration in subsequent iterations
* parameter source bugs in JSON store
* default task input source: outputs take precedence
* default task input source chosen should be nearest
* correct make_persistent method return types
* improve ElementSet input_sources validation
* improve ElementSet inputs/sequences validatation
* ValueSequence 'normalised_inputs_path' before _parameter is assigned
* sub-parameters now appear in ElementSet.input_sources
* sub-parameters now appear in EAR data_idx when they are in schema-level data_idx
* keys ordering in Action.generate_data_index to ensure processing works as intended
* EAR iteration index refers to position in element_iterations container!
* update param source for schema outputs in generate_data_index
* generate_data_index
* prepare_persistent_outputs cannot know EAR idx until initialise_EARs
* iteration index in Zarr store
* ElementerIteration index is now correct
* pass on pytest return code to API/CLI
* support element iterations in Zarr store
* Zarr store set_parameter
* test_action_rule: workaround for custom rule testing (see https://github.com/hpcflow/valida/issues/9)
* JSONPersistentStore: explicitly cast parameter data indices to strings on commit
* test_action_rule for custom rule
* various fixes for Element -> ElementIteration (JSON persistent only)
* add missing import to pyinstsaller hook
* add_iteration with a default value schema input
* add missing class to __init__
* pyinstaller build scripts
* **CLI:** wait command without args
* **GHA:** testing
* **GHA:** add app_name variable
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** test-shells
* **GHA:** test-shells
* **GHA:** test-shells
* **GHA:** test-shells
* **GHA:** test-shells
* **GHA:** test-shells
* **GHA:** test-shells
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **GHA:** testing
* **build:** GHA poetry install commands
* **config:** try fix
* **config:** reset-config CLI
* **config:** remove prints
* **config:** allow resetting the config if it is currently invalid
* **config:** account for IPython calling Config.__getattr__
* **config:** Config.set
* **config:** validation for schedulers
* **config:** tests
* **config:** tests
* **config:** callback_scheduler_set_up
* **config:** import_from_file
* **config:** update config import CLI with additional options
* **config:** fix config import CLI
* **config:** fix config import CLI
* **config:** import rename option could not be set to False
* **config:** try fix
* **config:** try fix
* **config:** try fix
* **config:** try fix
* **config:** try fix
* **config:** try fix
* **config:** try fix
* **config:** try fix
* **config:** try fix callbacks
* **config:** try fix
* **config:** try fix
* **config:** try fix
* **docs:** ensure _generated dir exists
* **gha:** update poetry check pre-commit rev
* **gha:** Correct typo in build wf file & template
* **gha:** Fix typo in build-exes wf temp & file
* **pyi:** add hidden imports
* **test:** mark config cache test as xfail
* **test:** rename file

### 👷 Build changes

* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* slightly increase black line-length
* update poetry lock
* update binary download links file [skip ci]
* sync updates from docs/CI repo
* sync CI workflows with upstream templates
* sync CI workflows with upstream templates
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* add scripts for sphinx-apidoc
* update binary download links file [skip ci]
* add auto-gen requirements
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* pre-commits
* poetry update again
* update binary download links file [skip ci]
* remove unused ci pre-commit
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge
* update binary download links file [skip ci]
* clean before pyinstaller run
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* temporarily use non-main github-support branch to test
* update binary download links file [skip ci]
* update deps
* update binary download links file [skip ci]
* revert "bump: 0.2.0a2 → 0.2.0a3 [skip ci]"
* try debugging more more
* try debugging more
* try debugging
* add inputs to build-exes
* use temporary branch in build-exes to test changes
* fix entrypoint
* fix pyinstaller entry in actions
* merge in develop
* change branch in test workflow, for testing
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* fix pyinstaller scripts
* revert "bump: 0.2.0a2 → 0.2.0a3 [skip ci]"
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge branch 'develop' into feat/imports
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* move tests to unit dir
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* try pyinstaller fix
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update GH workflows
* add hidden import for linux pyinstaller
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* try add hidden import
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* try add hidden import again
* update binary download links file [skip ci]
* lock
* merge in develop
* add some more time-its
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* try add tkinter import 2
* test on docker image as well
* update binary download links file [skip ci]
* remove debug print
* update binary download links file [skip ci]
* update GH workflow cache keys
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* CI issue https://github.com/psf/black/issues/2964
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge
* update binary download links file [skip ci]
* merge branch 'feat/templates' of https://github.com/hpcflow/hpcflow-new into feat/templates
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* use pyinstaller hook
* chmod+x pyinstaller make
* merge in feat/programs, which is ready for review in [#857](https://github.com/hpcflow/hpcflow/issues/857)
* merge branch 'develop' into feat/programs
* merge branch 'develop' into feat/templates
* update test programs
* use same test program for two tests
* fix dir generate_test_programs again
* fix dir generate_test_programs
* fix working dir in generate_test_programs
* update generate_test_programs
* update binary download links file [skip ci]
* use pyinstaller collect_data_files
* update binary download links file [skip ci]
* merge in develop
* update binary download links file [skip ci]
* use main branch of github support
* use main branch of github support
* update poetry version
* merge branch 'develop' into build/update-poetry
* fixes to `generate_test_programs`
* add macos to `generate_test_programs`
* try updating poetry to the current version, 2.1.3, again
* try updating poetry to the current version, 2.1.3
* merge branch 'develop' into feat/templates
* merge branch 'develop' into fix/commands-file-hash
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* add pyinstaller log level actions input
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* workflows
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* bump watchdog dependency to latest
* update binary download links file [skip ci]
* update poetry lock
* update binary download links file [skip ci]
* merge in develop
* update deps
* merge
* update gitignore
* updated poetry lock
* update binary download links file [skip ci]
* update poetry pre-commit
* update pyinstaller hooks
* more pyinstaller tweaks
* fix pyinstaller build on MacOS
* merge from develop
* group dependabot PRs for each package ecosystem
* update binary download links file [skip ci]
* merge
* update binary download links file [skip ci]
* update GH Actions workflows
* add missing data files
* update GHA workflows
* update binary download links file [skip ci]
* update poetry
* merge
* try to fix mac problem when using SDK
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* specify py3.13 in build-exes and release workflows
* update binary download links file [skip ci]
* merge in develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge in develop; might not work yet
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* partial merge of test_utils.py from develop
* update binary download links file [skip ci]
* update poetry lock file
* merge some selective updates from develop
* update binary download links file [skip ci]
* merge GHA workflow updates from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* merge branch 'develop' into refactor/jobscript
* correct license and bump pyinstaller
* bump zarr
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update platformdirs
* update binary download links file [skip ci]
* sync GHA updates
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update GHAs to fix deprecation warnings
* update binary download links file [skip ci]
* update GHAs to fix deprecation warnings
* update GHAs to fix deprecation warnings
* update GHAs to fix deprecation warnings
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* sync upstream GHA templates
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* sync upstream GHA templates
* sync upstream GHA templates
* update binary download links file [skip ci]
* sync upstream GHA templates
* bump papermill to fix jupyter tests
* bump test_pre_python to Python 3.13
* bump CI python versions, test on 3.12
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* deps
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge upstream python-release-workflow
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge upstream python-release-workflow
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update lock
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* bump ipykernel
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* sync-updates GH Actions workflow templates
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge develop into working
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* Updates GH actions workflows and adds test-pre-python.
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update GH Actions workflows
* sync-updates GH Actions workflow templates
* update binary download links file [skip ci]
* merge from develop
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* bump colorama
* bump zarr
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* merge from develop
* merge from develop
* revert "bump: 0.2.0a42 → 0.2.0a43 [skip ci]"
* merge from develop
* revert "build: update binary download links file [skip ci]"
* update binary download links file [skip ci]
* merge from develop
* add myself as .github owner?
* revert "bump: 0.2.0a42 → 0.2.0a43 [skip ci]"
* update deps
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update deps
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update deps
* merge branch develop into feat/submission
* update binary download links file [skip ci]
* update poetry lock
* update python version constraint (3.8 to 3.11)
* Update relase actions workflow.
* Update build-exes workflow
* Update build-exes workflow
* Updated actions workflows
* Updated all actions workflows
* merge branch feat/loops into feat/submission
* update binary download links file [skip ci]
* merge develop
* merge develop
* update binary download links file [skip ci]
* bump deps + remove helper group
* merge develop
* merge from remote
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* poetry lock
* update binary download links file [skip ci]
* merge
* update binary download links file [skip ci]
* merge
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* Add compress script (bash)
* Add compress script (powershell)
* merge branch 'aplowman/develop' into feat/server
* merge branch 'develop' into aplowman/develop
* add watchdog dep
* update binary download links file [skip ci]
* merge from develop
* Update pyinstaller make scripts
* Fix failing test workflow on fork
* update binary download links file [skip ci]
* merge develop
* allow tests to run frozen
* update deps
* update binary download links file [skip ci]
* Update make scripts.
* use poetry dep groups
* add test extra
* remove unused 'include'
* Update make scripts
* revert "bump: 0.2.0a9 → 0.2.0a10 [skip ci]"
* add empty init file back to sdk data
* revert "bump: 0.2.0a9 → 0.2.0a10 [skip ci]"
* Add sep folder for onefile, onefolder build
* Add onefile build to ipyinstaller makefiles
* update binary download links file [skip ci]
* merge develop
* add back sdk data hiddenimport!
* update binary download links file [skip ci]
* revert "bump: 0.2.0a9 → 0.2.0a10 [skip ci]"
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* add empty init py in tests
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* update binary download links file [skip ci]
* add pyi hidden import
* repeat release
* **GHA:** run tests on frozen app
* **GHA:** update py vers
* **GHA:** template updates
* **GHA:** update os vers
* **GHA:** remove pytest module restriction
* **GHA:** Update workflow templates
* **GHA:** Update workflow YAML files
* **GHA:** Update workflow templates and files
* **GHA:** Update build workflow template & file
* **GHA:** don't run test on push
* **deps:** bump the pip-dependencies group with 7 updates
* **deps:** bump the pip-dependencies group across 1 directory with 15 updates
* **deps:** bump the github-actions-dependencies group with 2 updates
* **deps:** bump the pip-dependencies group with 5 updates
* **deps:** bump the github-actions-dependencies group with 2 updates
* **deps:** bump the pip-dependencies group with 3 updates
* **deps:** bump the pip-dependencies group across 1 directory with 9 updates
* **deps:** bump the pip-dependencies group with 3 updates
* **deps:** bump the pip-dependencies group with 3 updates
* **deps:** bump the pip-dependencies group with 2 updates
* **deps:** bump the pip-dependencies group across 1 directory with 7 updates
* **deps:** bump the pip-dependencies group with 7 updates
* **deps:** bump the github-actions-dependencies group with 3 updates
* **deps:** bump Vampire/setup-wsl from 3 to 5
* **deps:** bump actions/upload-artifact from 3 to 4
* **deps:** bump actions/add-to-project from 0.4.0 to 1.0.2
* **deps:** bump softprops/action-gh-release from 1 to 2
* **deps:** bump hpcflow/github-support from 0.1 to 0.3
* **deps:** bump click from 8.0.4 to 8.1.8
* **deps:** bump fasteners from 0.17.3 to 0.19
* **deps:** bump valida from 0.2.0 to 0.7.5
* **deps:** bump actions/checkout
* **deps:** bump actions/checkout from 3 to 4
* **deps:** bump aiohttp from 3.11.14 to 3.11.16
* **deps:** bump actions/download-artifact from 3 to 4
* **deps:** bump actions/setup-python from 4 to 5
* **deps:** bump the pip-dependencies group across 1 directory with 7 updates
* **deps:** bump the github-actions-dependencies group with 2 updates
* **deps:** bump the pip-dependencies group with 3 updates
* **deps:** bump typing-extensions from 4.13.0 to 4.13.2
* **deps:** bump requests in the pip-dependencies group
* **deps:** bump the pip-dependencies group across 1 directory with 13 updates
* **deps:** bump the pip-dependencies group with 8 updates
* **deps:** bump the pip-dependencies group with 4 updates
* **deps:** bump the pip-dependencies group across 1 directory with 20 updates
* **deps:** bump rich in the pip-dependencies group
* **deps:** bump Vampire/setup-wsl
* **deps:** bump the pip-dependencies group with 10 updates
* **deps:** bump actions/setup-python
* **deps:** bump the github-actions-dependencies group with 2 updates
* **deps:** bump the pip-dependencies group with 4 updates
* **deps:** bump the pip-dependencies group across 1 directory with 11 updates
* **deps-dev:** bump the pip-dependencies group with 6 updates
* **deps-dev:** bump the pip-dependencies group with 6 updates
* **deps-dev:** bump the pip-dependencies group with 5 updates
* **deps-dev:** bump pre-commit from 2.21.0 to 4.2.0
* **deps-dev:** bump commitizen from 2.42.1 to 4.6.0
* **deps-dev:** bump scipy-stubs from 1.15.2.1 to 1.15.2.2
* **deps-dev:** bump the pip-dependencies group across 1 directory with 3 updates
* **deps-dev:** bump types-psutil in the pip-dependencies group
* **deps-dev:** bump black from 22.12.0 to 25.1.0
* **deps-dev:** bump the pip-dependencies group across 1 directory with 4 updates
* **deps-dev:** bump types-psutil in the pip-dependencies group
* **deps-dev:** bump the pip-dependencies group with 2 updates
* **deps-dev:** bump black in the pip-dependencies group
* **deps-dev:** bump the pip-dependencies group with 2 updates
* **deps-dev:** bump sphinx-click from 4.4.0 to 6.0.0
* **gha:** Update release & build-exes workflows.
* **gha:** Update build-exes wf template & file
* **gha:** Update release & build-exes workflows
* **gha:** Update pyinstaller make files
* **gha:** Update build-exes template & workflow
* **gha:** Update release wf with pyinst ondir
* **gha:** Update build-exes wf template and file
* **gha:** Update release & build-exes workflows
* **gha:** Compress onedir output for release
* **gha:** Update build-exes wf template and file
* **gha:** Update build workflow file & template
* **pyi:** fix custom hook
* **pyinstaller:** Update pyinstaller make files
* **workflow:** Fix failing test wokflow on fork

### 🔄 Updates

* clear doc-string for latin-hypercube


<a name="v0.0.1"></a>
## [v0.0.1](https://github.com/hpcflow/hpcflow/compare/v0.1.16...v0.0.1) - 2022.12.09

### Other changes

* add workflow to main to enable running

### ✨ Features

* revert version

### 👷 Build changes

* initial setup


<a name="v0.1.16"></a>
## [v0.1.16](https://github.com/hpcflow/hpcflow/compare/v0.1.15...v0.1.16) - 2021.06.06


<a name="v0.1.15"></a>
## [v0.1.15](https://github.com/hpcflow/hpcflow/compare/v0.1.14...v0.1.15) - 2021.04.10


<a name="v0.1.14"></a>
## [v0.1.14](https://github.com/hpcflow/hpcflow/compare/v0.1.13...v0.1.14) - 2021.02.05


<a name="v0.1.13"></a>
## [v0.1.13](https://github.com/hpcflow/hpcflow/compare/v0.1.12...v0.1.13) - 2021.01.18


<a name="v0.1.12"></a>
## [v0.1.12](https://github.com/hpcflow/hpcflow/compare/v0.1.11...v0.1.12) - 2020.12.16


<a name="v0.1.11"></a>
## [v0.1.11](https://github.com/hpcflow/hpcflow/compare/v0.1.10...v0.1.11) - 2020.08.25


<a name="v0.1.10"></a>
## [v0.1.10](https://github.com/hpcflow/hpcflow/compare/v0.1.9...v0.1.10) - 2020.07.07


<a name="v0.1.9"></a>
## [v0.1.9](https://github.com/hpcflow/hpcflow/compare/v0.1.8...v0.1.9) - 2020.06.09


<a name="v0.1.8"></a>
## [v0.1.8](https://github.com/hpcflow/hpcflow/compare/v0.1.7...v0.1.8) - 2020.06.09


<a name="v0.1.7"></a>
## [v0.1.7](https://github.com/hpcflow/hpcflow/compare/v0.1.6...v0.1.7) - 2020.05.12


<a name="v0.1.6"></a>
## [v0.1.6](https://github.com/hpcflow/hpcflow/compare/v0.1.5...v0.1.6) - 2020.05.11


<a name="v0.1.5"></a>
## [v0.1.5](https://github.com/hpcflow/hpcflow/compare/v0.1.4...v0.1.5) - 2020.05.07


<a name="v0.1.4"></a>
## [v0.1.4](https://github.com/hpcflow/hpcflow/compare/v0.1.3...v0.1.4) - 2020.05.07


<a name="v0.1.3"></a>
## [v0.1.3](https://github.com/hpcflow/hpcflow/compare/v0.1.2...v0.1.3) - 2020.05.07


<a name="v0.1.2"></a>
## [v0.1.2](https://github.com/hpcflow/hpcflow/compare/v0.1.1...v0.1.2) - 2020.05.06


<a name="v0.1.1"></a>
## v0.1.1 - 2019.06.14

