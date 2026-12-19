"""Click CLI options that are used as decorators in multiple modules."""

from __future__ import annotations
from pathlib import Path
from typing import TYPE_CHECKING
import click

from hpcflow.sdk.core import ALL_TEMPLATE_FORMATS
from hpcflow.sdk.core.environment import Environment
from hpcflow.sdk.persistence.defaults import DEFAULT_STORE_FORMAT
from hpcflow.sdk.persistence.discovery import ALL_STORE_FORMATS

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.workflow import Workflow


def print_local_workflow_ids(
    app: BaseApp, workflow: Workflow, submitted_js: Mapping[int, Sequence[int]]
) -> None:
    """Print the latest local ID for each submission that submitted jobscripts."""
    if not any(submitted_js.values()):
        return
    known = app.read_known_submissions_file()
    latest_ids = {
        item["sub_idx"]: item["local_id"]
        for item in known
        if item["path"] == str(workflow.path) and submitted_js.get(item["sub_idx"])
    }
    for sub_idx in submitted_js:
        if sub_idx in latest_ids:
            click.echo(latest_ids[sub_idx])


class BoolOrString(click.ParamType):
    """Custom Click parameter type to accepts a bool or a choice of strings."""

    name = "bool-or-string"

    def __init__(self, allowed_strings, true_strings=None, false_strings=None):
        self.allowed_strings = allowed_strings
        self.true_strings = true_strings if true_strings else ["true", "yes", "on"]
        self.false_strings = false_strings if false_strings else ["false", "no", "off"]

    def convert(self, value, param, ctx):
        # Check if the value is a boolean
        if isinstance(value, bool):
            return value

        # Normalize value to string
        value = str(value).lower()

        # Check if the value is one of the true strings
        if value in self.true_strings:
            return True

        # Check if the value is one of the false strings
        if value in self.false_strings:
            return False

        # If the value matches neither, it must be one of the expected strings
        if value not in self.allowed_strings:
            allowed_fmt = ", ".join(f"{i!r}" for i in self.allowed_strings)
            self.fail(
                message=f"{value} is not a valid boolean or one of {allowed_fmt}.",
                param=param,
                ctx=ctx,
            )

        return value


def sub_tasks_callback(ctx, param, value: str | None) -> list[int] | None:
    """
    Parse subtasks.
    """
    if value:
        return [int(i) for i in value.split(",")]
    else:
        return None


#: Standard option
format_option = click.option(
    "--format",
    type=click.Choice(ALL_TEMPLATE_FORMATS),
    default=None,
    help=(
        'If specified, one of "json" or "yaml". This forces parsing from a '
        "particular format."
    ),
)
#: Standard option
path_option = click.option(
    "--path",
    type=click.Path(exists=True),
    help=(
        "The directory in which the workflow will be generated. If not specified, the "
        "config item `default_workflow_path` will be used; if that is not set, the "
        "current directory is used."
    ),
)
#: Standard option
name_option = click.option(
    "--name",
    help=(
        "The name of the workflow. If specified, the workflow directory will be "
        "`path` joined with `name`. If not specified the workflow template name "
        "will be used, in combination with a date-timestamp."
    ),
)
#: Standard option
name_timestamp_option = click.option(
    "--name-timestamp/--name-no-timestamp",
    "name_add_timestamp",
    is_flag=True,
    default=None,
    help=(
        "If True, suffix the workflow name with a date-timestamp. A default value can be "
        " set with the config item `workflow_name_add_timestamp`; otherwise set to "
        "`True`."
    ),
)
#: Standard option
name_dir_option = click.option(
    "--name-dir/--name-no-dir",
    "name_use_dir",
    is_flag=True,
    default=None,
    help=(
        "If True, and `--name-timestamp` is also True, the workflow directory name "
        "will be just the date-timestamp, and will be contained within a parent "
        "directory corresponding to the workflow name. A default value can be set with "
        "the config item `workflow_name_use_dir`; otherwise set to `False`."
    ),
)
#: Standard option
overwrite_option = click.option(
    "--overwrite",
    is_flag=True,
    default=False,
    help=(
        "If True and the workflow directory (`path` + `name`) already exists, "
        "the existing directory will be overwritten."
    ),
)
#: Standard option
store_option = click.option(
    "--store",
    type=click.Choice(ALL_STORE_FORMATS),
    help="The persistent store type to use.",
    default=DEFAULT_STORE_FORMAT,
)

#: Standard option
ts_fmt_option = click.option(
    "--ts-fmt",
    help=(
        "The datetime format to use for storing datetimes. Datetimes are always "
        "stored in UTC (because Numpy does not store time zone info), so this "
        "should not include a time zone name."
    ),
)
#: Standard option
ts_name_fmt_option = click.option(
    "--ts-name-fmt",
    help=(
        "The datetime format to use when generating the workflow name, where it "
        "includes a timestamp."
    ),
)

#: Standard option
variables_option = click.option(
    "-v",
    "--var",
    "variables",
    type=(str, str),
    multiple=True,
    help=(
        "Workflow template variable value to be substituted in to the template file or "
        "string. Multiple variable values can be specified."
    ),
)
#: Standard option
js_parallelism_option = click.option(
    "--js-parallelism",
    help=(
        "If True, allow multiple jobscripts to execute simultaneously. If "
        "'scheduled'/'direct', only allow simultaneous execution of scheduled/direct "
        "jobscripts. Raises if set to True, 'scheduled', or 'direct', but the store type "
        "does not support the `jobscript_parallelism` feature. If not set, jobscript "
        "parallelism will be used if the store type supports it, for scheduled "
        "jobscripts only."
    ),
    type=BoolOrString(["direct", "scheduled"]),
)
#: Standard option
wait_option = click.option(
    "--wait",
    help=("If True, this command will block until the workflow execution is complete."),
    is_flag=True,
    default=False,
)
#: Standard option
follow_option = click.option(
    "-f",
    "--follow",
    help=(
        "Follow direct jobscript stdout and stderr until execution finishes. "
        "Non-direct schedulers are not supported. Implies --wait. "
        "Ctrl+C stops following without cancelling execution."
    ),
    is_flag=True,
    default=False,
)
#: Standard option
check_envs_option = click.option(
    "--check-envs/--no-check-envs",
    default=None,
    help=(
        "Run available environment checks on the submission host before launching jobs. "
        "Report unsupported environments. Does not install packages or pull images. "
        "Defaults to the check_envs config item (default: on)."
    ),
)
#: Standard option
warn_on_validation_failure_option = click.option(
    "--warn-on-validation-failure",
    "warn_on_validation_failure",
    metavar="ENVIRONMENT",
    multiple=True,
    help=(
        "Report a failed check-output validation (e.g. a version check) of the named "
        "environment as a warning instead of an error. Failing check commands still "
        "fail. Repeat for more environments."
    ),
)
#: Standard option
record_env_versions_option = click.option(
    "--record-env-versions/--no-record-env-versions",
    default=None,
    help=(
        "Capture Python package inventories once per jobscript at execution time. "
        "Defaults to the record_env_versions config item (default: on)."
    ),
)


def check_warn_on_validation_failure(
    app: BaseApp, check_envs: bool | None, warn_on_validation_failure: Sequence[str]
) -> None:
    """Reject ``--warn-on-validation-failure`` when environment checks are disabled."""
    if warn_on_validation_failure and (
        check_envs is False
        or (check_envs is None and not app.config.get("check_envs"))
    ):
        raise click.UsageError("--warn-on-validation-failure requires --check-envs.")
#: Standard option
delete_option = click.option(
    "--delete",
    help=(
        "Permanently delete the workflow, without confirmation, once execution has "
        "finished, regardless of success. Implies --wait. The workflow is not deleted "
        "if waiting is interrupted with Ctrl+C."
    ),
    is_flag=True,
    default=False,
)
#: Standard option
add_to_known_opt = click.option(
    "--add-to-known/--no-add-to-known",
    default=True,
    help="If True, add this submission to the known-submissions file.",
)
#: Standard option
print_idx_opt = click.option(
    "--print-idx",
    help="If True, print the submitted jobscript indices for each submission index.",
    is_flag=True,
    default=False,
)
#: Standard option
ret_id_opt = click.option(
    "--ret-id",
    help=(
        "Print the local workflow ID after submission (one per submitted submission). "
        "Requires --add-to-known."
    ),
    is_flag=True,
    default=False,
)
#: Standard option
tasks_opt = click.option(
    "--tasks",
    help=(
        "List of comma-separated task indices to include in this submission. By default "
        "all tasks are included."
    ),
    callback=sub_tasks_callback,
)
#: Standard option
cancel_opt = click.option(
    "--cancel",
    help="Immediately cancel the submission. Useful for testing and benchmarking.",
    is_flag=True,
    default=False,
)
#: Standard option
submit_status_opt = click.option(
    "--status/--no-status",
    help="If True, display a live status to track submission progress.",
    default=True,
)
#: Standard option
submit_quiet_opt = click.option(
    "--quiet",
    help="If True, do not print anything about workflow submission.",
    default=False,
    is_flag=True,
)
#: Standard option
wait_quiet_opt = click.option(
    "--quiet",
    help="If True, do not print anything (e.g. when jobscripts have completed).",
    default=False,
    is_flag=True,
)
#: Standard option
cancel_quiet_opt = click.option(
    "--quiet",
    help="If True, do not print anything (e.g. which jobscripts where cancelled).",
    default=False,
    is_flag=True,
)
#: Standard option
force_arr_opt = click.option(
    "--force-array",
    help=(
        "Used to force the use of job arrays, even if the scheduler does not support it. "
        "This is provided for testing purposes only."
    ),
    is_flag=True,
    default=False,
)
#: Standard option
min_jobscripts_opt = click.option(
    "--min-jobscripts/--no-min-jobscripts",
    help=(
        "Minimise the total number of jobscripts by performing as many merges as "
        "possible. This may merge otherwise independent jobscripts, such that they are "
        "run sequentially rather than in parallel."
    ),
    default=True,
)

#: Standard option
make_status_opt = click.option(
    "--status/--no-status",
    help="If True, display a live status to track workflow creation progress.",
    default=True,
)

#: Standard option
add_sub_opt = click.option(
    "--add-submission",
    help=("If True, add a submission to the workflow (but do not submit)."),
    is_flag=True,
    default=False,
)

#: Standard option
zip_path_opt = click.option(
    "--path",
    default=".",
    help=(
        "Path at which to create the new zipped workflow. If this is an existing "
        "directory, the zip file will be created within this directory. Otherwise, this "
        "path is assumed to be the full file path to the new zip file."
    ),
)
#: Standard option
zip_overwrite_opt = click.option(
    "--overwrite",
    is_flag=True,
    default=False,
    help="If set, any existing file will be overwritten.",
)
#: Standard option
zip_log_opt = click.option("--log", help="Path to a log file to use during zipping.")
#: Standard option
zip_include_execute_opt = click.option("--include-execute", is_flag=True)
#: Standard option
zip_include_rechunk_backups_opt = click.option("--include-rechunk-backups", is_flag=True)
#: Standard option
zip_consolidate_opt = click.option(
    "--consolidate/--no-consolidate",
    default=True,
    show_default=True,
    help=(
        "Consolidate array-output shard archives into one file per output before "
        "zipping, which makes zipping much faster."
    ),
)
array_output_temp_dir_opt = click.option(
    "--temp-dir",
    type=click.Path(exists=True, file_okay=False, writable=True, path_type=Path),
    default=None,
    help="Directory for decompressed array-output buffers during consolidation (default: WORKFLOW/parameters/array_outputs/.tmp/).",
)

#: Standard option
unzip_path_opt = click.option(
    "--path",
    default=".",
    help=(
        "Path at which to create the new unzipped workflow. If this is an existing "
        "directory, the new workflow directory will be created within this directory. "
        "Otherwise, this path will represent the new workflow directory path."
    ),
)
#: Standard option
unzip_log_opt = click.option("--log", help="Path to a log file to use during unzipping.")

#: Standard option
rechunk_backup_opt = click.option(
    "--backup/--no-backup",
    default=True,
    help=("First copy a backup of the array to a directory ending in `.bak`."),
)
#: Standard option
rechunk_chunk_size_opt = click.option(
    "--chunk-size",
    type=click.INT,
    default=None,
    help=(
        "New chunk size (array items per chunk). If unset (as by default), the array "
        "will be rechunked to a single chunk array (i.e with a chunk size equal to the "
        "array's shape)."
    ),
)
#: Standard option
rechunk_status_opt = click.option(
    "--status/--no-status",
    default=True,
    help="If True, display a live status to track rechunking progress.",
)
#: Standard option
cancel_status_opt = click.option(
    "--status/--no-status",
    default=True,
    help="If True, display a live status to track cancel progress.",
)
#: Standard option
list_js_max_js_opt = click.option(
    "--max-js", type=click.INT, help="Display up to this jobscript only."
)
#: Standard option
list_js_jobscripts_opt = click.option(
    "--jobscripts", help="Comma-separated list of jobscript indices to show."
)
#: Standard option
list_task_js_max_js_opt = click.option(
    "--max-js", type=click.INT, help="Include jobscripts up to this jobscript only."
)
#: Standard option
list_task_js_task_names_opt = click.option(
    "--task-names", help="Comma-separated list of task name sub-strings to show."
)
#: Standard option
list_js_width_opt = click.option(
    "--width", type=click.INT, help="Width in characters of the table to print."
)
#: Standard option
jobscript_std_array_idx_opt = click.option(
    "--array-idx",
    type=click.INT,
    help=(
        "For array jobs only, the job array index whose standard stream is to be printed."
    ),
)
#: Standard option
env_add_replace_opt = click.option(
    "--replace/--no-replace",
    is_flag=True,
    default=False,
    help="If True, replace an existing environment with the same name and specifiers.",
)
#: Standard option
env_add_source_file_opt = click.option(
    "--env-source-file",
    type=click.Path(),
    help="The environment source file to save the environment to, if specified.",
)
#: Standard option
env_add_source_file_name_opt = click.option(
    "--file-name",
    type=click.STRING,
    default=Environment.DEFAULT_CONFIGURED_ENVS_FILE,
    help=(
        "The file name of the environment source file within the app config "
        "directory to save the environment to, if `--env-source-file` is not "
        "provided."
    ),
)
#: Standard option
pytest_file_or_dir_opt = click.option(
    "--file",
    multiple=True,
    help=(
        "Paths to test files or directories to include in the Pytest run. If "
        "relative paths are provided, they are assumed to be relative to the root "
        "'tests' directory (so that passing `--file '.'` runs all tests). If not "
        "provided, all tests are run. Multiple are allowed."
    ),
)
#: Standard option
template_updates_opt = click.option(
    "--update",
    "updates",
    multiple=True,
    nargs=2,
    help=(
        "Template data to update, with the first argument being a dot-delimited path, "
        "and the second being the value to update to. Multiple are allowed."
    ),
)
#: Standard option
template_resource_opt = click.option(
    "--resource",
    "resources",
    multiple=True,
    nargs=2,
    help=(
        "Updates to template-level resource items for the `any` scope Multiple are "
        "allowed."
    ),
)
#: Standard option
template_config_opt = click.option(
    "--config",
    multiple=True,
    nargs=2,
    help="Updates to template-level config items. Multiple are allowed.",
)
#: Standard option
timeit_opt = click.option(
    "--timeit",
    help=(
        "Time function pathways as the code executes and write out a summary at the "
        "end. Only functions decorated by `TimeIt.decorator` are included."
    ),
    is_flag=True,
)
#: Standard option
timeit_exec_opt = click.option(
    "--timeit",
    help=(
        "Time run execution function pathways as the code executes and write out a "
        "summary to the app-std file. Only functions decorated by `TimeIt.decorator` "
        "are included."
    ),
    is_flag=True,
)
#: Standard option
modify_js_opt = click.option(
    "--modify-js",
    help=(
        "If True, pause before submitting each jobscript, print the new jobscript's "
        "path and await confirmation before continuing submission. This allows ad hoc "
        "modifications to the jobscript to be made."
    ),
    is_flag=True,
)


def _add_doc_from_help(*args):
    """
    Attach the ``help`` field of each of its arguments as its ``__doc__``.
    Only necessary because the wrappers in Click don't do this for us.

    :meta private:
    """
    # Yes, this is ugly!
    from types import SimpleNamespace

    for opt in args:
        ns = SimpleNamespace()
        params = getattr(opt(ns), "__click_params__", [])
        if params:
            help = getattr(params[0], "help", "")
            if help:
                opt.__doc__ = f"Click option decorator: {help}"


_add_doc_from_help(
    format_option,
    path_option,
    name_option,
    overwrite_option,
    store_option,
    ts_fmt_option,
    ts_name_fmt_option,
    variables_option,
    js_parallelism_option,
    wait_option,
    follow_option,
    delete_option,
    check_envs_option,
    warn_on_validation_failure_option,
    record_env_versions_option,
    add_to_known_opt,
    print_idx_opt,
    ret_id_opt,
    tasks_opt,
    cancel_opt,
    submit_status_opt,
    submit_quiet_opt,
    wait_quiet_opt,
    cancel_quiet_opt,
    force_arr_opt,
    min_jobscripts_opt,
    make_status_opt,
    zip_path_opt,
    zip_overwrite_opt,
    zip_log_opt,
    zip_include_execute_opt,
    zip_include_rechunk_backups_opt,
    zip_consolidate_opt,
    array_output_temp_dir_opt,
    unzip_path_opt,
    unzip_log_opt,
    rechunk_backup_opt,
    rechunk_chunk_size_opt,
    rechunk_status_opt,
    cancel_status_opt,
    list_js_max_js_opt,
    list_js_jobscripts_opt,
    list_task_js_max_js_opt,
    list_task_js_task_names_opt,
    list_js_width_opt,
    jobscript_std_array_idx_opt,
    env_add_replace_opt,
    env_add_source_file_opt,
    env_add_source_file_name_opt,
    pytest_file_or_dir_opt,
    template_updates_opt,
    template_resource_opt,
    template_config_opt,
    timeit_opt,
    timeit_exec_opt,
    modify_js_opt,
)
