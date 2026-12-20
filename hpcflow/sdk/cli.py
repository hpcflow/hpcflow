"""
Command line interface implementation.
"""

from __future__ import annotations
from collections.abc import Iterator
import contextlib
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import click
from click.core import ParameterSource
from colorama import init as colorama_init
from termcolor import colored  # type: ignore
from typing import Any, TYPE_CHECKING
from rich import box
from rich.console import Console
from rich.pretty import pprint
from rich.table import Table
from rich.text import Text

from hpcflow import __version__, _app_name
from hpcflow.sdk.config.cli import get_config_CLI
from hpcflow.sdk.config.errors import ConfigError
from hpcflow.sdk.core import utils
from hpcflow.sdk.core.enums import EARStatus
from hpcflow.sdk.core.execute import Executor
from hpcflow.sdk.demo.cli import get_demo_software_CLI, get_demo_workflow_CLI
from hpcflow.sdk.environment_checks import DEFAULT_PYTHON_CHECK_TIMEOUT
from hpcflow.sdk.cli_common import (
    format_option,
    path_option,
    name_option,
    name_timestamp_option,
    name_dir_option,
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
    check_warn_on_validation_failure,
    record_env_versions_option,
    add_to_known_opt,
    print_idx_opt,
    ret_id_opt,
    print_local_workflow_ids,
    tasks_opt,
    cancel_opt,
    submit_status_opt,
    submit_quiet_opt,
    wait_quiet_opt,
    cancel_quiet_opt,
    force_arr_opt,
    min_jobscripts_opt,
    make_status_opt,
    add_sub_opt,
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
    _add_doc_from_help,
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
from hpcflow.sdk.helper.cli import get_helper_CLI
from hpcflow.sdk.log import TimeIt
from hpcflow.sdk.core.workflow import Workflow
from hpcflow.sdk.submission.shells import ALL_SHELLS, DEFAULT_SHELL_NAMES
from hpcflow.sdk.submission.jobscript import Jobscript
from hpcflow.sdk.submission.submission import Submission
from hpcflow.sdk.submission.schedulers.sge import SGEPosix

if TYPE_CHECKING:
    from rich.status import Status
    from typing import Literal
    from .app import BaseApp
    from .core.environment import Environment

#: Standard option
string_option = click.option(
    "--string",
    is_flag=True,
    default=False,
    help="Determines if passing a file path or a string.",
)
#: Standard option
workflow_ref_type_opt = click.option(
    "--ref-type",
    "-r",
    type=click.Choice(("assume-id", "id", "name", "path")),
    default="assume-id",
    help="Interpret a reference as a registered ID, workflow name, path, or guess. Use -- -1 for the latest submitted workflow.",
)

#: Get the current workflow from the context.
_pass_workflow = click.make_pass_decorator(Workflow)
#: Get the current submission from the context.
_pass_submission = click.make_pass_decorator(Submission)
#: Get the current jobscript from the context.
_pass_js = click.make_pass_decorator(Jobscript)

_add_doc_from_help(string_option, workflow_ref_type_opt)


class ErrorPropagatingClickContext(click.Context):
    """A click Context class that passes on exception information.

    Using the standard `click.Context` class, exceptions raised when using a resource specified
    with `ctx.with_resource(my_ctx_manager())` are not passed on to the `__exit__` method of
    `my_ctx_manager`. See: https://github.com/pallets/click/issues/2447.

    Examples
    --------
    >>> @click.group()
    ... @click.pass_context
    ... def cli(ctx):
    ...     ctx.with_resource(my_context_manager())
    ... cli.context_class = ErrorPropagatingClickContext

    """

    def __exit__(self, exc_type, exc_value, tb):
        self._depth -= 1
        if self._depth == 0:
            self._exit_stack.__exit__(exc_type, exc_value, tb)
            self._exit_stack = contextlib.ExitStack()
        click.core.pop_context()


@contextlib.contextmanager
def redirect_std_to_file_click(file, mode: str = "a"):
    def ignore(exc):
        """Do not intercept Click's `Exit` exception when the exit code is zero."""
        if type(exc) is click.exceptions.Exit:
            if exc.exit_code == 0:
                return True
            return exc.exit_code
        return 1  # default exit code

    with utils.redirect_std_to_file(file=file, ignore=ignore):
        yield


def parse_jobscript_wait_spec(jobscripts: str) -> dict[int, list[int]]:
    """
    Parse a jobscript wait specification.
    """
    sub_js_idx_dct = {}
    for sub_i in jobscripts.split(";"):
        sub_idx_str, js_idx_lst_str = sub_i.split(":")
        sub_js_idx_dct[int(sub_idx_str)] = [int(i) for i in js_idx_lst_str.split(",")]
    return sub_js_idx_dct


def _set_help_name(cmd: click.Group | click.Command, app: BaseApp):
    """
    Update the help string of the command to contain the name of the application.
    """
    if cmd.help:
        cmd.help = cmd.help.format(app_name=app.name)


def _make_API_CLI(app: BaseApp):
    """Generate the CLI for the main functionality."""

    @click.command(name="make")
    @click.argument("template_file_or_str")
    @string_option
    @format_option
    @path_option
    @name_option
    @name_timestamp_option
    @name_dir_option
    @overwrite_option
    @store_option
    @ts_fmt_option
    @ts_name_fmt_option
    @variables_option
    @template_updates_opt
    @template_resource_opt
    @template_config_opt
    @make_status_opt
    @add_sub_opt
    @js_parallelism_option
    @force_arr_opt
    @min_jobscripts_opt
    def make_workflow(
        template_file_or_str: str,
        string: bool,
        format: Literal["json", "yaml"] | None,
        path: Path | None,
        name: str | None,
        name_add_timestamp: bool | None,
        name_use_dir: bool | None,
        overwrite: bool,
        store: str,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        variables: list[tuple[str, str]] | None = None,
        updates: list[tuple[str, str]] | None = None,
        resources: list[tuple[str, str]] | None = None,
        config: list[tuple[str, str]] | None = None,
        status: bool = True,
        add_submission: bool = False,
        js_parallelism: bool = True,
        force_array: bool = False,
        min_jobscripts: bool = True,
    ):
        """Generate a new {app_name} workflow.

        TEMPLATE_FILE_OR_STR is either a path to a template file in YAML or JSON
        format, or a YAML/JSON string.

        """
        wk_or_sub = app.make_workflow(
            template_file_or_str=template_file_or_str,
            is_string=string,
            template_format=format,
            path=path,
            name=name,
            name_add_timestamp=name_add_timestamp,
            name_use_dir=name_use_dir,
            overwrite=overwrite,
            store=store,
            ts_fmt=ts_fmt,
            ts_name_fmt=ts_name_fmt,
            variables=dict(variables) if variables is not None else None,
            updates={tuple(key.split(".")): val for key, val in (updates or [])} or None,
            resources=dict(resources) if resources is not None else None,
            config=dict(config) if config is not None else None,
            status=status,
            add_submission=add_submission,
            JS_parallelism=js_parallelism,
            force_array=force_array,
            min_jobscripts=min_jobscripts,
        )
        if add_submission:
            assert isinstance(wk_or_sub, Submission)
            click.echo(wk_or_sub.workflow.path)
        else:
            assert isinstance(wk_or_sub, Workflow)
            click.echo(wk_or_sub.path)

    @click.command(name="go")
    @click.argument("template_file_or_str")
    @string_option
    @format_option
    @path_option
    @name_option
    @name_timestamp_option
    @name_dir_option
    @overwrite_option
    @store_option
    @ts_fmt_option
    @ts_name_fmt_option
    @variables_option
    @template_updates_opt
    @template_resource_opt
    @template_config_opt
    @js_parallelism_option
    @min_jobscripts_opt
    @wait_option
    @follow_option
    @delete_option
    @check_envs_option
    @warn_on_validation_failure_option
    @add_to_known_opt
    @print_idx_opt
    @ret_id_opt
    @tasks_opt
    @cancel_opt
    @submit_status_opt
    @submit_quiet_opt
    @record_env_versions_option
    @timeit_exec_opt
    @modify_js_opt
    def make_and_submit_workflow(
        template_file_or_str: str,
        string: bool,
        format: Literal["json", "yaml"] | None,
        path: Path | None,
        name: str | None,
        name_add_timestamp: bool | None,
        name_use_dir: bool | None,
        overwrite: bool,
        store: str,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        variables: list[tuple[str, str]] | None = None,
        updates: list[tuple[str, str]] | None = None,
        resources: list[tuple[str, str]] | None = None,
        config: list[tuple[str, str]] | None = None,
        js_parallelism: bool | None = None,
        min_jobscripts: bool = True,
        modify_js: bool = False,
        wait: bool = False,
        add_to_known: bool = True,
        print_idx: bool = False,
        ret_id: bool = False,
        tasks: list[int] | None = None,
        cancel: bool = False,
        status: bool = True,
        quiet: bool = False,
        timeit: bool = False,
        follow: bool = False,
        delete: bool = False,
        check_envs: bool | None = None,
        warn_on_validation_failure: tuple[str, ...] = (),
        record_env_versions: bool | None = None,
    ):
        """Generate and submit a new {app_name} workflow.

        TEMPLATE_FILE_OR_STR is either a path to a template file in YAML or JSON
        format, or a YAML/JSON string.

        """
        # TODO: allow submitting a persistent workflow via this command?
        if ret_id and not add_to_known:
            raise click.UsageError("--ret-id requires --add-to-known.")
        check_warn_on_validation_failure(app, check_envs, warn_on_validation_failure)
        out = app.make_and_submit_workflow(
            template_file_or_str=template_file_or_str,
            is_string=string,
            template_format=format,
            path=path,
            name=name,
            name_add_timestamp=name_add_timestamp,
            name_use_dir=name_use_dir,
            overwrite=overwrite,
            store=store,
            ts_fmt=ts_fmt,
            ts_name_fmt=ts_name_fmt,
            variables=dict(variables) if variables is not None else None,
            updates={tuple(key.split(".")): val for key, val in (updates or [])} or None,
            resources=dict(resources) if resources is not None else None,
            config=dict(config) if config is not None else None,
            JS_parallelism=js_parallelism,
            min_jobscripts=min_jobscripts,
            modify_js=modify_js,
            wait=wait,
            follow=follow,
            delete=delete,
            check_envs=check_envs,
            warn_on_validation_failure=warn_on_validation_failure,
            add_to_known=add_to_known,
            return_idx=print_idx or ret_id,
            tasks=tasks,
            cancel=cancel,
            status=status,
            quiet=quiet,
            timeit=timeit,
            record_env_versions=record_env_versions,
        )
        if print_idx:
            assert isinstance(out, tuple)
            click.echo(out[1])
        if ret_id:
            assert isinstance(out, tuple)
            print_local_workflow_ids(app, out[0], out[1])

    @click.command(context_settings={"ignore_unknown_options": True})
    @pytest_file_or_dir_opt
    @click.argument("pytest_args", nargs=-1, type=click.UNPROCESSED)
    @click.pass_context
    def test(ctx: click.Context, pytest_args: tuple[str], file: tuple[str]):
        """Run {app_name} test suite.

        PYTEST_ARGS are arguments passed on to Pytest.

        """
        ctx.exit(app.run_tests(test_dirs=file, pytest_args=pytest_args))

    @click.command(context_settings={"ignore_unknown_options": True})
    @pytest_file_or_dir_opt
    @click.argument("pytest_args", nargs=-1, type=click.UNPROCESSED)
    @click.pass_context
    def test_hpcflow(ctx: click.Context, pytest_args: tuple[str], file: tuple[str]):
        """Run hpcFlow test suite.

        PYTEST_ARGS are arguments passed on to Pytest.

        """
        ctx.exit(app.run_hpcflow_tests(test_dirs=file, pytest_args=pytest_args))

    commands = [
        make_workflow,
        make_and_submit_workflow,
        test,
    ]
    for cmd in commands:
        _set_help_name(cmd, app)

    if app.name != "hpcFlow":
        # `test_hpcflow` is the same as `test` for the hpcflow app no need to add both:
        commands.append(test_hpcflow)

    return commands


def _make_workflow_submission_jobscript_CLI(app: BaseApp):
    """Generate the CLI for interacting with existing workflow submission
    jobscripts."""

    @click.group(name="js")
    @_pass_submission
    @click.pass_context
    @click.argument("js_idx", type=click.INT)
    def jobscript(ctx: click.Context, sb: Submission, js_idx: int):
        """Interact with existing {app_name} workflow submission jobscripts.

        JS_IDX is the jobscript index within the submission object.

        """
        ctx.obj = sb.jobscripts[js_idx]

    @jobscript.command(name="res")
    @_pass_js
    def resources(job: Jobscript):
        """Get resources associated with this jobscript."""
        click.echo(job.resources.__dict__)

    @jobscript.command(name="deps")
    @_pass_js
    def dependencies(job: Jobscript):
        """Get jobscript dependencies."""
        click.echo(job.dependencies)

    @jobscript.command()
    @_pass_js
    def path(job: Jobscript):
        """Get the file path to the jobscript."""
        click.echo(job.jobscript_path)

    @jobscript.command()
    @_pass_js
    def show(job: Jobscript):
        """Show the jobscript file."""
        with job.jobscript_path.open("rt") as fp:
            click.echo(fp.read())

    @jobscript.command()
    @jobscript_std_array_idx_opt
    @_pass_js
    def stdout(job: Jobscript, array_idx: int):
        """Print the contents of the standard output stream file."""
        job.print_stdout(array_idx=array_idx)

    @jobscript.command()
    @jobscript_std_array_idx_opt
    @_pass_js
    def stderr(job: Jobscript, array_idx: int):
        """Print the contents of the standard error stream file."""
        job.print_stderr(array_idx=array_idx)

    _set_help_name(jobscript, app)
    return jobscript


def _make_workflow_submission_CLI(app: BaseApp):
    """Generate the CLI for interacting with existing workflow submissions."""

    @click.group(name="sub")
    @_pass_workflow
    @click.pass_context
    @click.argument("sub_idx", type=click.INT)
    def submission(ctx: click.Context, wf: Workflow, sub_idx: int):
        """Interact with existing {app_name} workflow submissions.

        SUB_IDX is the submission index.

        """
        ctx.obj = wf.submissions[sub_idx]

    @submission.command("status")
    @_pass_submission
    def status(sb: Submission):
        """Get the submission status."""
        click.echo(sb.status.name.lower())

    @submission.command("submitted-js")
    @_pass_submission
    def submitted_JS(sb: Submission):
        """Get a list of jobscript indices that have been submitted."""
        click.echo(sb.submitted_jobscripts)

    @submission.command("outstanding-js")
    @_pass_submission
    def outstanding_JS(sb: Submission):
        """Get a list of jobscript indices that have not yet been submitted."""
        click.echo(sb.outstanding_jobscripts)

    @submission.command("needs-submit")
    @_pass_submission
    def needs_submit(sb: Submission):
        """Check if this submission needs submitting."""
        click.echo(sb.needs_submit)

    @submission.command("get-active-jobscripts")
    @_pass_submission
    def get_active_jobscripts(sb: Submission):
        """Show active jobscripts and their jobscript-element states."""
        pprint(sb.get_active_jobscripts(as_json=True))

    @submission.command()
    @_pass_submission
    def get_scheduler_job_IDs(sb: Submission):
        """Print jobscript scheduler job IDs."""
        job_IDs = sb.get_scheduler_job_IDs()
        if job_IDs:
            print("\n".join(job_IDs))

    @submission.command()
    @_pass_submission
    def get_process_IDs(sb: Submission):
        """Print jobscript process IDs."""
        proc_IDs = sb.get_process_IDs()
        if proc_IDs:
            print("\n".join(str(i) for i in proc_IDs))

    @submission.command()
    @list_js_max_js_opt
    @list_js_jobscripts_opt
    @list_js_width_opt
    @_pass_submission
    def list_jobscripts(
        sb: Submission, max_js: int | None, jobscripts: str | None, width: int | None
    ):
        """Print a table listing jobscripts and associated information."""
        jobscripts_ = [int(i) for i in jobscripts.split(",")] if jobscripts else None
        sb.list_jobscripts(max_js=max_js, jobscripts=jobscripts_, width=width)

    @submission.command()
    @list_task_js_max_js_opt
    @list_task_js_task_names_opt
    @list_js_width_opt
    @_pass_submission
    def list_task_jobscripts(
        sb: Submission,
        max_js: int | None,
        task_names: str | None,
        width: int | None,
    ):
        """Print a table listing tasks and their associated jobscripts."""
        task_names_ = list(task_names.split(",")) if task_names else None
        sb.list_task_jobscripts(task_names=task_names_, max_js=max_js, width=width)

    _set_help_name(submission, app)
    submission.add_command(_make_workflow_submission_jobscript_CLI(app))
    return submission


def _make_workflow_CLI(app: BaseApp):
    """Generate the CLI for interacting with existing workflows."""

    def coordinate_option(*names, help):
        def callback(ctx, param, value):
            from hpcflow.sdk.monitoring.run_filters import index_selection

            try:
                index_selection(value, param.name or "Coordinates")
            except ValueError as error:
                raise click.BadParameter(str(error), ctx=ctx, param=param) from error
            return value

        return click.option(
            *names,
            callback=callback,
            help=help + " Accepts comma-separated values and inclusive ranges (0,2-5).",
        )

    def run_columns_callback(ctx, param, value):
        if value is None:
            return None
        from hpcflow.sdk.monitoring.run_columns import run_columns

        try:
            return run_columns(value)
        except ValueError as error:
            raise click.BadParameter(str(error), ctx=ctx, param=param) from error

    def task_names_callback(ctx, param, value):
        from hpcflow.sdk.monitoring.run_filters import task_names

        try:
            task_names(value)
        except ValueError as error:
            raise click.BadParameter(str(error), ctx=ctx, param=param) from error
        return value

    @click.group()
    @click.argument("workflow_ref")
    @workflow_ref_type_opt
    @click.pass_context
    def workflow(ctx: click.Context, workflow_ref: str, ref_type: str | None):
        """Interact with existing {app_name} workflows.

        WORKFLOW_REF is a registered local ID, an exact workflow name, or a path.

        """
        workflow_path = app._resolve_workflow_reference(workflow_ref, ref_type)
        ctx.obj = app.Workflow(workflow_path)

    @workflow.command(name="submit")
    @js_parallelism_option
    @wait_option
    @follow_option
    @delete_option
    @check_envs_option
    @warn_on_validation_failure_option
    @add_to_known_opt
    @print_idx_opt
    @ret_id_opt
    @tasks_opt
    @cancel_opt
    @submit_status_opt
    @submit_quiet_opt
    @timeit_exec_opt
    @modify_js_opt
    @_pass_workflow
    def submit_workflow(
        wf: Workflow,
        js_parallelism: bool | None = None,
        wait: bool = False,
        add_to_known: bool = True,
        modify_js: bool = False,
        print_idx: bool = False,
        ret_id: bool = False,
        tasks: list[int] | None = None,
        cancel: bool = False,
        status: bool = True,
        quiet: bool = False,
        timeit: bool = False,
        follow: bool = False,
        delete: bool = False,
        check_envs: bool | None = None,
        warn_on_validation_failure: tuple[str, ...] = (),
    ):
        """Submit the workflow."""
        if ret_id and not add_to_known:
            raise click.UsageError("--ret-id requires --add-to-known.")
        check_warn_on_validation_failure(app, check_envs, warn_on_validation_failure)
        out = wf.submit(
            JS_parallelism=js_parallelism,
            wait=wait,
            follow=follow,
            delete=delete,
            check_envs=check_envs,
            warn_on_validation_failure=warn_on_validation_failure,
            add_to_known=add_to_known,
            modify_js=modify_js,
            return_idx=True,
            tasks=tasks,
            cancel=cancel,
            status=status,
            quiet=quiet,
            timeit=timeit,
        )
        if print_idx:
            click.echo(out)
        if ret_id:
            print_local_workflow_ids(app, wf, out)

    @workflow.command(name="debug-execute-run")
    @click.option("--run-id", type=click.IntRange(min=0), help="Global run ID to debug.")
    @click.option(
        "--first-failed",
        is_flag=True,
        help="Select the lowest-ID errored or interrupted run.",
    )
    @click.option(
        "--direct", is_flag=True, help="Execute commands without the scheduler."
    )
    @click.option("--yes", "-y", is_flag=True, help="Execute without pausing for edits.")
    @_pass_workflow
    def debug_execute_run(
        wf: Workflow, run_id: int | None, first_failed: bool, direct: bool, yes: bool
    ) -> None:
        """Debug a run without saving workflow outputs or changing run state.

        Files are generated in a unique submission tmp directory. Edit them before
        confirming execution. User scripts can still affect external paths/services.
        """
        from hpcflow.sdk.submission.debug import prepare_debug_run

        if (run_id is not None) == first_failed:
            raise click.UsageError("Specify exactly one of --run-id and --first-failed.")
        try:
            debug_run = prepare_debug_run(
                wf, run_id=run_id, first_failed=first_failed, direct=direct
            )
        except (ValueError, OSError) as error:
            raise click.ClickException(str(error)) from error
        click.echo(f"Debug run {debug_run.run_id}: {debug_run.directory}")
        click.echo(f"Jobscript: {debug_run.jobscript_path}")
        click.echo(f"Commands: {debug_run.commands_path}")
        if debug_run.script_path is not None:
            click.echo(f"Script: {debug_run.script_path}")
        click.echo(
            "Working files are copied; workflow outputs/status will not be saved. "
            "Script-written external paths/services are not isolated."
        )
        if not yes:
            click.confirm("You may now edit these files. Execute debug run?", abort=True)
        try:
            result = debug_run.execute()
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            raise click.ClickException(str(error)) from error
        if isinstance(result, int):
            click.echo(f"Debug exit code: {result}. Logs: {debug_run.directory}")
            if result:
                raise click.exceptions.Exit(result)
        else:
            click.echo(f"Submitted debug job {result}. Logs: {debug_run.directory}")

    @workflow.command(name="add-submission")
    @js_parallelism_option
    @tasks_opt
    @force_arr_opt
    @min_jobscripts_opt
    @submit_status_opt
    @timeit_exec_opt
    @record_env_versions_option
    @_pass_workflow
    def add_submission(
        wf: Workflow,
        js_parallelism=None,
        tasks=None,
        force_array=False,
        min_jobscripts=True,
        status=True,
        timeit=False,
        record_env_versions=None,
    ):
        """Add a new submission to the workflow, but do not submit."""
        wf.add_submission(
            JS_parallelism=js_parallelism,
            tasks=tasks,
            force_array=force_array,
            min_jobscripts=min_jobscripts,
            status=status,
            timeit=timeit,
            record_env_versions=record_env_versions,
        )

    @workflow.command(name="wait")
    @click.option(
        "-j",
        "--jobscripts",
        help=(
            "Wait for only these jobscripts to finish. Jobscripts should be specified by "
            "their submission index, followed by a colon, followed by a comma-separated "
            "list of jobscript indices within that submission (no spaces are allowed). "
            "To specify jobscripts across multiple submissions, use a semicolon to "
            "separate patterns like these."
        ),
    )
    @wait_quiet_opt
    @follow_option
    @_pass_workflow
    def wait(wf: Workflow, jobscripts: str | None, quiet: bool, follow: bool):
        js_spec = parse_jobscript_wait_spec(jobscripts) if jobscripts else None
        wf.wait(sub_js=js_spec, quiet=quiet, follow=follow)

    @workflow.command(name="abort-run")
    @click.option("--submission", type=click.INT, default=-1)
    @click.option("--task", type=click.INT)
    @click.option("--element", type=click.INT)
    @_pass_workflow
    def abort_run(wf: Workflow, submission: int, task: int, element: int):
        """Abort the specified run."""
        wf.abort_run(
            submission_idx=submission,
            task_idx=task,
            element_idx=element,
        )

    @workflow.command(name="get-param")
    @click.argument("index", type=click.INT)
    @_pass_workflow
    def get_parameter(wf: Workflow, index: int):
        """Get a parameter value by data index."""
        click.echo(wf.get_parameter_data(index))

    @workflow.command(name="export-array-output")
    @click.argument("name")
    @click.argument("output_path", type=click.Path(dir_okay=False))
    @click.option("--task", type=click.INT, metavar="TASK_INSERT_ID")
    @click.option(
        "--run-id", type=click.INT, multiple=True, help="Repeat for each run ID."
    )
    @click.option("--element-idx", type=click.INT, multiple=True)
    @click.option("--iteration-idx", type=click.INT, multiple=True)
    @click.option("--sort/--no-sort", default=True, show_default=True)
    @click.option("--overwrite", is_flag=True, help="Replace an existing output file.")
    @_pass_workflow
    def export_array_output(
        wf: Workflow,
        name: str,
        output_path: str,
        task: int | None,
        run_id: tuple[int, ...],
        element_idx: tuple[int, ...],
        iteration_idx: tuple[int, ...],
        sort: bool,
        overwrite: bool,
    ):
        """Export NAME as one NPY file at OUTPUT_PATH.

        Without --task or --run-id, export all saved runs for NAME. With --task, select by
        task insert ID and optionally filter elements and iterations (repeatable).
        By default use all elements and their final non-skipped iterations.
        Inconsistent selected shapes raise an error. Existing files require --overwrite.
        """
        if task is None:
            if element_idx or iteration_idx:
                raise click.UsageError(
                    "--element-idx and --iteration-idx require --task."
                )
            destination = wf.export_array_output(
                name, run_id or None, output_path, sort=sort, overwrite=overwrite
            )
        else:
            if run_id:
                raise click.UsageError("--run-id cannot be combined with --task.")
            destination = wf.tasks.get(insert_ID=task).export_array_output(
                name,
                output_path,
                element_idx=element_idx or None,
                iteration_idx=iteration_idx or None,
                sort=sort,
                overwrite=overwrite,
            )
        click.echo(destination)

    @workflow.command(name="consolidate-array-outputs")
    @click.argument("names", nargs=-1)
    @array_output_temp_dir_opt
    @click.option(
        "--status/--no-status",
        default=True,
        help="If True, display a live status while consolidating.",
    )
    @_pass_workflow
    def consolidate_array_outputs(
        wf: Workflow, names: tuple[str, ...], status: bool, temp_dir: Path | None
    ):
        """Merge shard archives of array outputs into one file per output.

        Each NAME's shard archives are merged into a single
        parameters/array_outputs/NAME/consolidated.zip file and the shards are then
        removed. With no NAMES, consolidate every array output. Safe to repeat: runs
        saved after an earlier consolidation are folded in.
        """
        results = wf.consolidate_array_outputs(
            names or None, status=status, temp_dir=temp_dir
        )
        for name, path in results.items():
            click.echo(f"{name}: {path}")

    @workflow.command(name="get-param-source")
    @click.argument("index", type=click.INT)
    @_pass_workflow
    def get_parameter_source(wf: Workflow, index: int):
        """Get a parameter source by data index."""
        click.echo(wf.get_parameter_source(index))

    @workflow.command(name="get-all-params")
    @_pass_workflow
    def get_all_parameters(wf: Workflow):
        """Get all parameter values."""
        click.echo(wf.get_all_parameter_data())

    @workflow.command(name="is-param-set")
    @click.argument("index", type=click.INT)
    @_pass_workflow
    def is_parameter_set(wf: Workflow, index: int):
        """Check if a parameter specified by data index is set."""
        click.echo(wf.is_parameter_set(index))

    @workflow.command(name="show-runs")
    @coordinate_option(
        "--task",
        "--task-idx",
        "task_idx",
        help="Filter zero-based task indices in workflow order.",
    )
    @coordinate_option("--task-id", help="Filter stable task insertion IDs.")
    @click.option(
        "--task-name",
        callback=task_names_callback,
        help="Filter exact task unique names, comma-separated.",
    )
    @coordinate_option(
        "--element",
        "--element-idx",
        "element_idx",
        help="Filter element indices within their tasks.",
    )
    @coordinate_option(
        "--iteration",
        "--iteration-idx",
        "iteration_idx",
        help="Filter iteration indices within their elements.",
    )
    @coordinate_option(
        "--action", "--action-idx", "action_idx", help="Filter action indices."
    )
    @coordinate_option("--run-id", "--run-ids", "run_id", help="Filter global run IDs.")
    @coordinate_option(
        "--run-idx", "--attempt", "run_idx", help="Filter per-action attempt indices."
    )
    @click.option(
        "-c",
        "--columns",
        callback=run_columns_callback,
        help="Comma-separated columns in display order, or all: run_id,task,task_id,task_idx,task_name,element,iteration,action,action_idx,action_name,run_idx,submission,jobscript,array_idx,state,exit_code,host,start,end,duration,end_size,end_size_bytes. End sizes sum recorded regular-file sizes from snapshot_end without scanning the directory.",
    )
    @click.option(
        "--state",
        type=click.Choice(list(EARStatus.__members__), case_sensitive=False),
        help="Show only action runs in this state; omit to show all runs.",
    )
    @_pass_workflow
    def show_runs(
        wf: Workflow,
        state: str | None,
        task_idx,
        task_id,
        task_name,
        element_idx,
        iteration_idx,
        action_idx,
        run_id,
        run_idx,
        columns,
    ):
        """List action attempts with coordinate filters and selectable execution data.

        Coordinate filters are combined with AND. Run IDs are global; run indices
        identify per-action attempts. Array indices are zero-based, and serial jobs
        have no array index. No scheduler queries are made.
        """
        options = {
            "task_idx": task_idx,
            "task_id": task_id,
            "task_name": task_name,
            "element_idx": element_idx,
            "iteration_idx": iteration_idx,
            "action_idx": action_idx,
            "run_id": run_id,
            "run_idx": run_idx,
            "columns": columns,
        }
        wf.show_runs(
            state=state,
            **{name: value for name, value in options.items() if value is not None},
        )

    @workflow.command(name="show-outputs")
    @click.option(
        "--output", "output_name", help="Select an output name or dot-delimited path."
    )
    @click.option(
        "--full", is_flag=True, help="Expand selected values instead of previewing them."
    )
    @click.option(
        "--limit",
        type=click.IntRange(min=1),
        default=100,
        show_default=True,
        help="Maximum number of matching rows.",
    )
    @_pass_workflow
    def show_outputs(
        wf: Workflow, output_name: str | None, full: bool, limit: int
    ) -> None:
        """Show saved output parameters without querying the scheduler."""
        from rich.console import Console
        from hpcflow.sdk.monitoring.outputs import output_table

        if full and output_name is None:
            raise click.UsageError("--full requires --output.")
        try:
            table = output_table(wf, limit=limit, output_name=output_name, full=full)
        except (OSError, ValueError) as error:
            raise click.ClickException(str(error)) from error
        Console().print(table)

    @workflow.command(name="show-env-versions")
    @click.option(
        "--sub", "submission_idx", type=click.IntRange(min=0), help="Submission index."
    )
    @click.option(
        "--js",
        "jobscript_idx",
        type=click.IntRange(min=0),
        help="Jobscript index within each selected submission.",
    )
    @click.option("--env", "environment", help="Environment name.")
    @click.option(
        "--run-id",
        type=click.IntRange(min=0),
        help="Select the environment observation for this run's jobscript.",
    )
    @click.option(
        "-d",
        "--dists",
        "distributions",
        is_flag=True,
        help="List the distributions in each selected inventory.",
    )
    @click.option(
        "-p",
        "--package",
        "packages",
        help="Only list these distributions: comma-separated names or patterns (numpy,damask*). Implies --dists.",
    )
    @click.option(
        "--check-provisioning",
        is_flag=True,
        help="Compare installed packages with the saved provisioning record.",
    )
    @click.option("--json", "as_json", is_flag=True, help="Print JSON instead of tables.")
    @_pass_workflow
    def show_env_versions(
        wf: Workflow,
        submission_idx: int | None,
        jobscript_idx: int | None,
        environment: str | None,
        run_id: int | None,
        distributions: bool,
        packages: str | None,
        check_provisioning: bool,
        as_json: bool,
    ):
        """Show Python environment inventories recorded at jobscript start.

        Inventories are recorded for submissions made with --record-env-versions,
        which is the default. Without --dists, print one row per jobscript
        observation of an environment.
        """
        try:
            wf.show_environment_versions(
                submission_idx=submission_idx,
                jobscript_idx=jobscript_idx,
                environment=environment,
                run_id=run_id,
                distributions=distributions,
                packages=packages,
                check_provisioning=check_provisioning,
                as_json=as_json,
            )
        except ValueError as error:
            raise click.UsageError(str(error)) from error

    @workflow.command(name="show-all-status")
    @_pass_workflow
    def show_all_EAR_statuses(wf: Workflow):
        """Show the submission status of all workflow EARs."""
        wf.show_all_EAR_statuses()

    @workflow.command(name="zip")
    @zip_path_opt
    @zip_overwrite_opt
    @zip_log_opt
    @zip_include_execute_opt
    @zip_include_rechunk_backups_opt
    @zip_consolidate_opt
    @array_output_temp_dir_opt
    @_pass_workflow
    def zip_workflow(
        wf: Workflow,
        path: str,
        overwrite: bool,
        log: str | None,
        include_execute: bool,
        include_rechunk_backups: bool,
        consolidate: bool,
        temp_dir: Path | None,
    ):
        """Generate a copy of the workflow in the zip file format in the current working
        directory."""
        click.echo(
            wf.zip(
                path=path,
                overwrite=overwrite,
                log=log,
                include_execute=include_execute,
                include_rechunk_backups=include_rechunk_backups,
                consolidate=consolidate,
                temp_dir=temp_dir,
            )
        )

    @workflow.command(name="unzip")
    @unzip_path_opt
    @unzip_log_opt
    @_pass_workflow
    def unzip_workflow(wf: Workflow, path: str, log: str | None):
        """Generate a copy of the zipped workflow in the submittable Zarr format in the
        current working directory."""
        click.echo(wf.unzip(path=path, log=log))

    @workflow.command(name="rechunk")
    @rechunk_backup_opt
    @rechunk_chunk_size_opt
    @rechunk_status_opt
    @_pass_workflow
    def rechunk(wf: Workflow, backup: bool, chunk_size: int, status: bool):
        """Rechunk metadata/runs and parameters/base arrays."""
        wf.rechunk(backup=backup, chunk_size=chunk_size, status=status)

    @workflow.command(name="rechunk-runs")
    @rechunk_backup_opt
    @rechunk_chunk_size_opt
    @rechunk_status_opt
    @_pass_workflow
    def rechunk_runs(wf: Workflow, backup: bool, chunk_size: int, status: bool):
        """Rechunk the metadata/runs array."""
        wf.rechunk_runs(backup=backup, chunk_size=chunk_size, status=status)

    @workflow.command(name="rechunk-parameter-base")
    @rechunk_backup_opt
    @rechunk_chunk_size_opt
    @rechunk_status_opt
    @_pass_workflow
    def rechunk_parameter_base(wf: Workflow, backup: bool, chunk_size: int, status: bool):
        """Rechunk the parameters/base array."""
        wf.rechunk_parameter_base(backup=backup, chunk_size=chunk_size, status=status)

    @workflow.command()
    @_pass_workflow
    def get_scheduler_job_IDs(wf: Workflow):
        """Print jobscript scheduler job IDs from all submissions of this workflow."""
        job_IDs = wf.get_scheduler_job_IDs()
        if job_IDs:
            print("\n".join(job_IDs))

    @workflow.command()
    @_pass_workflow
    def get_process_IDs(wf: Workflow):
        """Print jobscript process IDs from all submissions of this workflow."""
        proc_IDs = wf.get_process_IDs()
        if proc_IDs:
            print("\n".join(str(i) for i in proc_IDs))

    @workflow.command()
    @click.option(
        "--sub-idx",
        type=click.INT,
        default=0,
        help="Submission index whose jobscripts are to be shown.",
    )
    @list_js_max_js_opt
    @list_js_jobscripts_opt
    @list_js_width_opt
    @_pass_workflow
    def list_jobscripts(
        wf: Workflow,
        sub_idx: int,
        max_js: int | None,
        jobscripts: str | None,
        width: int | None,
    ):
        """Print a table listing jobscripts and associated information from the specified
        submission."""
        jobscripts_ = [int(i) for i in jobscripts.split(",")] if jobscripts else None
        wf.list_jobscripts(
            sub_idx=sub_idx, max_js=max_js, jobscripts=jobscripts_, width=width
        )

    @workflow.command()
    @click.option(
        "--sub-idx",
        type=click.INT,
        default=0,
        help="Submission index whose tasks are to be shown.",
    )
    @list_task_js_max_js_opt
    @list_task_js_task_names_opt
    @list_js_width_opt
    @_pass_workflow
    def list_task_jobscripts(
        wf: Workflow,
        sub_idx: int,
        max_js: int | None,
        task_names: str | None,
        width: int | None,
    ):
        """Print a table listing tasks and their associated jobscripts from the specified
        submission."""
        task_names_ = list(task_names.split(",")) if task_names else None
        wf.list_task_jobscripts(
            sub_idx=sub_idx, task_names=task_names_, max_js=max_js, width=width
        )

    _set_help_name(workflow, app)
    workflow.add_command(_make_workflow_submission_CLI(app))
    return workflow


def _make_submission_CLI(app: BaseApp):
    """Generate the CLI for submission related queries."""

    def OS_info_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        pprint(app.get_OS_info())
        ctx.exit()

    @click.group()
    @click.option(
        "--os-info",
        help="Print information about the operating system.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=OS_info_callback,
    )
    def submission():
        """Submission-related queries."""
        pass

    @submission.command("shell-info")
    @click.argument("shell_name", type=click.Choice(list(ALL_SHELLS)))
    @click.option("--exclude-os", is_flag=True, default=False)
    @click.pass_context
    def shell_info(ctx: click.Context, shell_name: str, exclude_os: bool):
        """Show information about the specified shell, such as the version."""
        pprint(app.get_shell_info(shell_name, exclude_os))
        ctx.exit()

    @submission.group("scheduler")
    @click.argument("scheduler_name")
    @click.pass_context
    def scheduler(ctx: click.Context, scheduler_name: str):
        ctx.obj = app.get_scheduler(scheduler_name, os.name)

    pass_scheduler = click.make_pass_decorator(SGEPosix)

    @scheduler.command()
    @pass_scheduler
    def get_login_nodes(scheduler: SGEPosix):
        pprint(scheduler.get_login_nodes())

    class _DateTimeJSONEncoder(json.JSONEncoder):
        def default(self, obj):
            if isinstance(obj, datetime):
                return obj.isoformat()
            return super().default(obj)

    @submission.command()
    @click.option(
        "as_json",
        "--json",
        is_flag=True,
        default=False,
        help="Do not format and only show JSON-compatible information.",
    )
    def get_known(as_json: bool = False):
        """Print known-submissions information as a formatted Python object."""
        out = app.get_known_submissions(as_json=as_json)
        if as_json:
            click.echo(json.dumps(out, cls=_DateTimeJSONEncoder))
        else:
            pprint(out)

    return submission


def _make_internal_CLI(app: BaseApp):
    """Generate the CLI for internal use."""

    @click.group()
    def internal(help: bool = True):  # TEMP
        """Internal CLI to be invoked by scripts generated by the app."""
        pass

    @internal.command(
        name="get-invoc-cmd"
    )  # explicit, because Click 8.2.0+ removes suffixes like "cmd" for some reason
    def get_invoc_cmd():
        """Get the invocation command for this app instance."""
        click.echo(app.run_time_info.invocation_command)

    @internal.command()
    @click.pass_context
    @click.option("--raise", "raise_opt", is_flag=True)
    @click.option("--click-exit-code", type=click.INT)
    @click.option("--sleep", type=click.INT)
    def noop(ctx, raise_opt, click_exit_code, sleep):
        """Used only in CLI tests."""
        if raise_opt:
            raise ValueError("internal noop raised!")
        elif click_exit_code is not None:
            ctx.exit(click_exit_code)
        elif sleep:
            time.sleep(sleep)

    @internal.group()
    @click.argument("path", type=click.Path(exists=True))
    @click.pass_context
    def workflow(ctx: click.Context, path: Path):
        """"""
        ctx.obj = app.Workflow(path)

    @workflow.command()
    @_pass_workflow
    @click.pass_context
    @click.argument("submission_idx", type=click.INT)
    @click.argument("jobscript_idx", type=click.INT)
    @click.argument("block_idx", type=click.INT)
    @click.argument("block_action_idx", type=click.INT)
    @click.argument("run_id", type=click.INT)
    def execute_run(
        ctx: click.Context,
        wf: Workflow,
        submission_idx: int,
        jobscript_idx: int,
        block_idx: int,
        block_action_idx: int,
        run_id: int,
    ):
        app.CLI_logger.info(f"execute commands for EAR ID {run_id!r}.")
        if TimeIt.active:
            TimeIt.title = ctx.command_path
        wf.execute_run(
            submission_idx=submission_idx,
            block_act_key=(jobscript_idx, block_idx, block_action_idx),
            run_ID=run_id,
        )

    @workflow.command()
    @_pass_workflow
    @click.argument("submission_idx", type=click.INT)
    @click.argument("jobscript_idx", type=click.INT)
    def execute_combined_runs(
        wf: Workflow,
        submission_idx: int,
        jobscript_idx: int,
    ):
        app.CLI_logger.info(
            f"execute command for combined scripts of jobscript {jobscript_idx}."
        )
        wf.execute_combined_runs(
            submission_idx=submission_idx,
            jobscript_idx=jobscript_idx,
        )

    @workflow.command(name="record-python-environments")
    @_pass_workflow
    @click.argument("submission_idx", type=click.INT)
    @click.argument("jobscript_idx", type=click.INT)
    def record_python_environments(
        wf: Workflow,
        submission_idx: int,
        jobscript_idx: int,
    ) -> None:
        """Capture and save Python inventories for a jobscript."""
        try:
            wf._record_python_environments(submission_idx, jobscript_idx)
        except OSError as exc:
            click.echo(
                f"Warning: failed to save runtime Python inventory: {exc}", err=True
            )

    @workflow.command()
    @_pass_workflow
    @click.pass_context
    @click.argument("name")
    @click.argument("value")
    @click.argument("ear_id", type=click.INT)
    @click.argument("cmd_idx", type=click.INT)
    @click.option("--stderr", is_flag=True, default=False)
    def save_parameter(
        ctx: click.Context,
        wf: Workflow,
        name: str,
        value: str,
        ear_id: int,
        cmd_idx: int,
        stderr: bool,
    ):
        app.CLI_logger.info(
            f"save parameter {name!r} for EAR ID {ear_id!r} and command index "
            f"{cmd_idx!r} (stderr={stderr!r})"
        )
        app.CLI_logger.debug(f"save parameter value is: {value!r}")
        if TimeIt.active:
            TimeIt.title = ctx.command_path
        with wf._store.cached_load():
            # TODO: load EAR once.
            value = wf.process_shell_parameter_output(
                name=name,
                value=value,
                EAR_ID=ear_id,
                cmd_idx=cmd_idx,
                stderr=stderr,
            )
            app.CLI_logger.debug(f"save parameter processed value is: {value!r}")
            wf.save_parameter(name=name, value=value, EAR_ID=ear_id)

    # TODO: in general, maybe the workflow command group can expose the simple Workflow
    # properties; maybe use a decorator on the Workflow property object to signify
    # inclusion?

    return internal


def _make_template_components_CLI(app: BaseApp):
    @click.command()
    def tc(help: bool = True):
        """For showing template component data."""
        pprint(app.template_components)

    return tc


def _make_show_CLI(app: BaseApp):
    def columns_callback(ctx, param, value):
        if value is None:
            return None
        from hpcflow.sdk.monitoring.columns import validate_columns

        try:
            return validate_columns([name.strip() for name in value.split(",")])
        except ValueError as error:
            raise click.BadParameter(str(error), ctx=ctx, param=param) from error

    def template_names_callback(ctx, param, value):
        from hpcflow.sdk.monitoring.filtering import template_names

        try:
            return template_names(value)
        except ValueError as error:
            raise click.BadParameter(str(error), ctx=ctx, param=param) from error

    def show_legend_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        app.show_legend()
        ctx.exit()

    @click.command()
    @click.argument("workflow_ref", required=False)
    @click.option(
        "-1",
        "latest_submission",
        is_flag=True,
        help="Select the workflow of the most recently submitted registered submission.",
    )
    @click.option(
        "--tname",
        "template_names",
        callback=template_names_callback,
        help="Filter by exact template name(s), separated by commas.",
    )
    @click.option(
        "--columns",
        callback=columns_callback,
        help="Comma-separated columns in display order; overrides show_columns or show_list_columns.",
    )
    @click.option(
        "--list",
        "list_only",
        is_flag=True,
        default=False,
        help="List all registered submissions without loading workflows or querying schedulers.",
    )
    @click.option(
        "--ref-type",
        type=click.Choice(["assume-id", "id", "name", "path"]),
        default="assume-id",
        help="Interpret WORKFLOW_REF as a local ID, registered workflow name, or path.",
    )
    @click.option(
        "-r",
        "--max-recent",
        type=click.IntRange(min=0),
        default=None,
        help="Maximum inactive submissions to show (default: show_max_recent; WORKFLOW_REF or --list: all).",
    )
    @click.option(
        "--ignore-scheduler-interval",
        is_flag=True,
        help="Force a scheduler query, bypassing show_scheduler_min_interval (default: 20 seconds).",
    )
    @click.option(
        "--use-cache",
        is_flag=True,
        default=False,
        help="Reformat saved observations without querying schedulers or reading workflow files.",
    )
    @click.option(
        "--no-update",
        is_flag=True,
        default=False,
        help=("Query states without writing submission history or caches."),
    )
    @click.option(
        "-f",
        "--full",
        is_flag=True,
        default=False,
        help="Alias for --view auto: grouped patterns, or task summaries for large workflows.",
    )
    @click.option(
        "--group-elements/--no-group-elements",
        default=True,
        help="Group identical elements, or show each element separately (implies --full).",
    )
    @click.option(
        "--view",
        type=click.Choice(["counts", "tasks", "detail", "auto"]),
        default=None,
        help="Show counts, task progress, exact grouped detail, or adaptive detail. Defaults to auto with WORKFLOW_REF, otherwise counts. Overrides --full.",
    )
    @click.option(
        "--group-iterations/--no-group-iterations",
        default=True,
        help="Group identical iterations, or show each iteration separately (implies --full).",
    )
    @click.option(
        "--no-group",
        is_flag=True,
        help="Show each element and iteration separately (implies --full).",
    )
    @click.option(
        "--status/--no-status",
        default=True,
        help="Show loading and scheduler-query progress.",
    )
    @click.option(
        "--include-missing",
        is_flag=True,
        default=False,
        help="Include registered workflows whose paths are missing or deleted.",
    )
    @click.option(
        "--include-loop-skipped",
        is_flag=True,
        default=False,
        help="Include runs skipped because a loop terminated (hidden by default).",
    )
    @click.option(
        "--legend",
        help="Display the legend for the `show` command output.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=show_legend_callback,
    )
    def show(
        workflow_ref,
        latest_submission: bool,
        ref_type,
        max_recent: int | None,
        full: bool,
        no_update: bool,
        include_loop_skipped: bool,
        list_only: bool,
        use_cache: bool,
        ignore_scheduler_interval: bool,
        columns: tuple[str, ...] | None,
        template_names: tuple[str, ...] | None,
        group_elements: bool,
        group_iterations: bool,
        no_group: bool,
        status: bool,
        include_missing: bool,
        view: str | None,
    ):
        """Show active and recent submissions for WORKFLOW_REF (ID, name, or path).

        IDs may be comma-separated. Use -1 for the most recently submitted
        registered workflow, or -- -1,42 to include it in an ID list.
        """
        from hpcflow.sdk.monitoring.views import resolve_view

        if latest_submission:
            if workflow_ref is not None:
                raise click.UsageError("Specify WORKFLOW_REF or -1, not both.")
            workflow_ref = "-1"
        try:
            resolve_view(
                view,
                full,
                group_elements and not no_group,
                group_iterations and not no_group,
            )
        except ValueError as error:
            raise click.UsageError(str(error)) from error
        app.show(
            max_recent=max_recent,
            full=full,
            no_update=no_update,
            workflow_ref=workflow_ref,
            ref_type=ref_type,
            include_loop_skipped=include_loop_skipped,
            list_only=list_only,
            use_cache=use_cache,
            ignore_scheduler_interval=ignore_scheduler_interval,
            columns=columns,
            template_names=template_names,
            group_elements=group_elements and not no_group,
            group_iterations=group_iterations and not no_group,
            status=status,
            include_missing=include_missing,
            view=view,
        )

    return show


def _make_unregister_CLI(app: BaseApp):
    """Generate the explicit registry-entry removal command."""

    def ids_callback(ctx, param, value):
        if value is None:
            return None
        from hpcflow.sdk.monitoring.references import parse_submission_ids

        try:
            ids = parse_submission_ids(value)
        except ValueError as error:
            raise click.BadParameter(str(error), ctx=ctx, param=param) from error
        return ",".join(map(str, ids)) if "," in value else ids[0]

    @click.command(name="unregister")
    @click.argument("submission_id", required=False, callback=ids_callback)
    @click.option(
        "--all",
        "all_submissions",
        is_flag=True,
        help="Unregister all inactive submissions and free their IDs.",
    )
    @click.option(
        "--include-active",
        is_flag=True,
        help="With --all, include active and unknown submissions too.",
    )
    def unregister(
        submission_id: int | str | None, all_submissions: bool, include_active: bool
    ):
        """Unregister IDs (comma-separated) or all inactive submissions.

        Jobs and workflow files are unaffected. Use -- -1 for the latest entry.
        """
        if all_submissions and submission_id is not None:
            raise click.UsageError("Specify SUBMISSION_ID or --all, not both.")
        if not all_submissions and submission_id is None:
            raise click.UsageError("Specify SUBMISSION_ID or --all.")
        if include_active and not all_submissions:
            raise click.UsageError("--include-active requires --all.")
        try:
            if all_submissions:
                removed = app.unregister(
                    all_submissions=True, include_active=include_active
                )
                count = len(removed or [])
                label = "submissions" if include_active else "inactive submissions"
                click.echo(f"Unregistered {count} {label}.")
            else:
                removed = app.unregister(submission_id)
                if isinstance(submission_id, str):
                    label = (
                        ",".join(map(str, removed))
                        if isinstance(removed, list)
                        else submission_id
                    )
                    click.echo(f"Unregistered submissions {label}.")
                elif submission_id == -1:
                    click.echo("Unregistered latest submission.")
                else:
                    click.echo(f"Unregistered submission {submission_id}.")
        except ValueError as error:
            raise click.ClickException(str(error)) from error

    return unregister


def _make_zip_CLI(app: BaseApp):
    @click.command(name="zip")
    @click.argument("workflow_ref")
    @zip_path_opt
    @zip_overwrite_opt
    @zip_log_opt
    @zip_include_execute_opt
    @zip_include_rechunk_backups_opt
    @zip_consolidate_opt
    @array_output_temp_dir_opt
    @workflow_ref_type_opt
    def zip_workflow(
        workflow_ref: str,
        path: str,
        overwrite: bool,
        log: str | None,
        include_execute: bool,
        include_rechunk_backups: bool,
        consolidate: bool,
        temp_dir: Path | None,
        ref_type: str | None,
    ):
        """Generate a copy of the specified workflow in the zip file format in the
        current working directory.

        WORKFLOW_REF is a registered local ID, an exact workflow name, or a path.
        """
        workflow_path = app._resolve_workflow_reference(workflow_ref, ref_type)
        wk = app.Workflow(workflow_path)
        click.echo(
            wk.zip(
                path=path,
                overwrite=overwrite,
                log=log,
                include_execute=include_execute,
                include_rechunk_backups=include_rechunk_backups,
                consolidate=consolidate,
                temp_dir=temp_dir,
            )
        )

    return zip_workflow


def _make_unzip_CLI(app: BaseApp):
    @click.command(name="unzip")
    @click.argument("workflow_path")
    @unzip_path_opt
    @unzip_log_opt
    def unzip_workflow(workflow_path: str, path: str, log: str | None):
        """Generate a copy of the specified zipped workflow in the submittable Zarr
        format in the current working directory.

        WORKFLOW_PATH is path of the zip file to unzip.

        """
        wk = app.Workflow(workflow_path)
        click.echo(wk.unzip(path=path, log=log))

    return unzip_workflow


def _make_cancel_CLI(app: BaseApp):
    @click.command()
    @click.argument("workflow_ref")
    @workflow_ref_type_opt
    @cancel_status_opt
    @cancel_quiet_opt
    def cancel(workflow_ref: str, ref_type: str | None, status: bool, quiet: bool):
        """Stop all running jobscripts of the specified workflow.

        WORKFLOW_REF is a registered local ID, an exact workflow name, or a path.
        IDs may be comma-separated. Use -- -1,42 to include the latest submission.

        """
        app.cancel(
            workflow_ref=workflow_ref, ref_is_path=ref_type, status=status, quiet=quiet
        )

    return cancel


def _make_rechunk_CLI(app: BaseApp):
    @click.command(name="rechunk")
    @click.argument("workflow_ref")
    @workflow_ref_type_opt
    @rechunk_backup_opt
    @rechunk_chunk_size_opt
    @rechunk_status_opt
    def rechunk(
        workflow_ref: str,
        ref_type: str | None,
        backup: bool,
        chunk_size: int,
        status: bool,
    ):
        """Rechunk metadata/runs and parameters/base arrays.

        WORKFLOW_REF is a registered local ID, an exact workflow name, or a path.

        """
        workflow_path = app._resolve_workflow_reference(workflow_ref, ref_type)
        wk = app.Workflow(workflow_path)
        wk.rechunk(backup=backup, chunk_size=chunk_size, status=status)

    return rechunk


def _make_open_CLI(app: BaseApp):
    @click.group(name="open")
    def open_file():
        """Open a file (for example {app_name}'s log file) using the default
        application."""

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def log(path: bool = False):
        """Open the {app_name} log file."""
        file_path = app.config.log_file_path
        if path:
            click.echo(file_path)
        else:
            utils.open_file(file_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def config(path: bool = False):
        """Open the {app_name} config file, or retrieve it's path."""
        file_path = app.config.config_file_path
        if path:
            click.echo(file_path)
        else:
            utils.open_file(file_path)

    @open_file.command()
    @click.option("--name")
    @click.option("--path", is_flag=True, default=False)
    def env_source(name: str | None = None, path: bool = False):
        """Open a named environment sources file, or the first one."""
        if not (sources := app.config.environment_sources):
            raise ValueError("No environment sources specified in the config file.")
        if not name:
            file_paths = [sources[0]]
        else:
            file_paths = [pth for pth in sources if pth.name == name]
        if not file_paths:
            raise ValueError(
                f"No environment source named {name!r} could be found; available "
                f"environment source files have names: {[pth.name for pth in sources]!r}"
            )

        assert len(file_paths) < 5  # don't open a stupid number of files
        for pth in file_paths:
            if path:
                click.echo(pth)
            else:
                utils.open_file(pth)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def known_subs(path: bool = False):
        """Open the v2 known-submissions registry."""
        from hpcflow.sdk.monitoring.registry import SubmissionRegistry

        file_path = SubmissionRegistry(app).path
        if path:
            click.echo(file_path)
        else:
            utils.open_file(file_path)

    @open_file.command()
    @click.argument("workflow_ref")
    @click.option("--path", is_flag=True, default=False)
    @workflow_ref_type_opt
    def workflow(workflow_ref: str, ref_type: str | None, path: bool = False):
        """Open a workflow directory using, for example, File Explorer on Windows."""
        workflow_path = app._resolve_workflow_reference(workflow_ref, ref_type)
        if path:
            click.echo(workflow_path)
        else:
            utils.open_file(workflow_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def user_data_dir(path: bool = False):
        dir_path = app._ensure_user_data_dir()
        if path:
            click.echo(dir_path)
        else:
            utils.open_file(dir_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def user_cache_dir(path: bool = False):
        dir_path = app._ensure_user_cache_dir()
        if path:
            click.echo(dir_path)
        else:
            utils.open_file(dir_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def user_runtime_dir(path: bool = False):
        dir_path = app._ensure_user_runtime_dir()
        if path:
            click.echo(dir_path)
        else:
            utils.open_file(dir_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def user_data_hostname_dir(path: bool = False):
        dir_path = app._ensure_user_data_hostname_dir()
        if path:
            click.echo(dir_path)
        else:
            utils.open_file(dir_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def user_cache_hostname_dir(path: bool = False):
        dir_path = app._ensure_user_cache_hostname_dir()
        if path:
            click.echo(dir_path)
        else:
            utils.open_file(dir_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def data_cache_dir(path: bool = False):
        dir_path = app._ensure_data_cache_dir()
        if path:
            click.echo(dir_path)
        else:
            utils.open_file(dir_path)

    @open_file.command()
    @click.option("--path", is_flag=True, default=False)
    def program_cache_dir(path: bool = False):
        dir_path = app._ensure_program_cache_dir()
        if path:
            click.echo(dir_path)
        else:
            utils.open_file(dir_path)

    _set_help_name(open_file, app)
    _set_help_name(log, app)
    _set_help_name(config, app)
    return open_file


def _make_data_CLI(app: BaseApp):
    """Generate the CLI for interacting with example data files that are used in demo
    workflows."""

    def list_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        # TODO: add a one-line description
        app.print_data_files()
        ctx.exit()

    def cache_all_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        app.cache_all_data_files()
        ctx.exit()

    def purge_all_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        app.purge_all_data_files()
        ctx.exit()

    def recache_all_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        app.recache_all_data_files()
        ctx.exit()

    @click.group()
    @click.option(
        "-l",
        "--list",
        help="Print available example data files, and whether they are cached.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=list_callback,
    )
    def data():
        """Interact with builtin demo data files."""

    @data.command("copy")
    @click.argument("file_name")
    @click.argument("destination")
    def copy_demo_data(file_name: str, destination: str):
        """Copy a demo data file to the specified location."""
        app.copy_data_file(file_key=file_name, dst=destination)

    @data.command("cache")
    @click.option(
        "--all",
        help="Cache all demo data files.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=cache_all_callback,
    )
    @click.option(
        "--exist-ok/--exist-not-ok",
        help="Whether to raise an exception if the file is already cached.",
        is_flag=True,
        default=True,
    )
    @click.argument("file_name")
    def cache_demo_data(file_name: str, exist_ok: bool):
        """Ensure a demo data file is in the demo data cache."""
        app.cache_data_file(file_name, exist_ok=exist_ok)

    @data.command("purge")
    @click.option(
        "--all",
        help="Delete all demo data files.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=purge_all_callback,
    )
    @click.option(
        "--exist-ok/--not-exist-ok",
        help=(
            "Whether to raise an exception if the file does not exist. False by default "
            "(i.e. do not raise if the file does not exist)."
        ),
        is_flag=True,
        default=False,
    )
    @click.argument("file_name")
    def purge_demo_data(file_name: str, exist_ok: bool):
        """Delete the cache of a demo data file."""
        app.purge_data_file(file_name, not_exist_ok=not exist_ok)

    @data.command("recache")
    @click.option(
        "--all",
        help="Recache all demo data files.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=recache_all_callback,
    )
    @click.option(
        "--exist-ok/--not-exist-ok",
        help=(
            "Whether to raise an exception if the file does not exist. False by default "
            "(i.e. do not raise if the file does not exist)."
        ),
        is_flag=True,
        default=False,
    )
    @click.argument("file_name")
    def recache_demo_data(file_name: str, exist_ok: bool):
        """Purge and then re-cache a demo data file."""
        app.recache_data_file(file_name, not_exist_ok=not exist_ok)

    @data.command()
    @click.argument("source", type=click.Path(exists=True, dir_okay=True))
    @click.option(
        "--overwrite",
        is_flag=True,
        default=False,
        help=(
            "If True, overwrite existing items in the cache directory; otherwise raise "
            "on items to be copied that already exist. Default is False."
        ),
    )
    def install_cache(source: Path, overwrite: bool):
        """Copy pre-existing cached data to the correct location."""
        app.install_data_cache(path=source, overwrite=overwrite)

    return data


def _make_program_CLI(app: BaseApp):
    """Generate the CLI for interacting with built-in programs."""

    def list_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        # TODO: add a one-line description
        app.print_programs()
        ctx.exit()

    def cache_all_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        app.cache_all_programs()
        ctx.exit()

    def purge_all_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        app.purge_all_programs()
        ctx.exit()

    def recache_all_callback(ctx: click.Context, param, value: bool):
        if not value or ctx.resilient_parsing:
            return
        app.recache_all_programs()
        ctx.exit()

    @click.group()
    @click.option(
        "-l",
        "--list",
        help="Print available built-in programs, and whether they are cached.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=list_callback,
    )
    def program():
        """Interact with builtin programs."""

    @program.command("copy")
    @click.argument("file_name")
    @click.argument("destination")
    def copy_program(file_name: str, destination: str):
        """Copy a builtin program to the specified location."""
        app.copy_program(file_key=file_name, dst=destination)

    @program.command("cache")
    @click.option(
        "--all",
        help="Cache all built-in programs.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=cache_all_callback,
    )
    @click.option(
        "--exist-ok/--exist-not-ok",
        help="Whether to raise an exception if the file is already cached.",
        is_flag=True,
        default=True,
    )
    @click.argument("file_name")
    def cache_program(file_name: str, exist_ok: bool):
        """Ensure a program file is in the demo data cache."""
        app.cache_program(file_name, exist_ok=exist_ok)

    @program.command("purge")
    @click.option(
        "--all",
        help="Delete all program files.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=purge_all_callback,
    )
    @click.option(
        "--exist-ok/--not-exist-ok",
        help=(
            "Whether to raise an exception if the file does not exist. False by default "
            "(i.e. do not raise if the file does not exist)."
        ),
        is_flag=True,
        default=False,
    )
    @click.argument("file_name")
    def purge_program(file_name: str, exist_ok: bool):
        """Delete the cache of a program file."""
        app.purge_program(file_name, not_exist_ok=not exist_ok)

    @program.command("recache")
    @click.option(
        "--all",
        help="Recache all program files.",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=recache_all_callback,
    )
    @click.option(
        "--exist-ok/--not-exist-ok",
        help=(
            "Whether to raise an exception if the file does not exist. False by default "
            "(i.e. do not raise if the file does not exist)."
        ),
        is_flag=True,
        default=False,
    )
    @click.argument("file_name")
    def recache_program(file_name: str, exist_ok: bool):
        """Purge and then re-cache a program."""
        app.recache_program(file_name, not_exist_ok=not exist_ok)

    @program.command()
    @click.argument("source", type=click.Path(exists=True, dir_okay=True))
    @click.option(
        "--overwrite",
        is_flag=True,
        default=False,
        help=(
            "If True, overwrite existing items in the cache directory; otherwise raise "
            "on items to be copied that already exist. Default is False."
        ),
    )
    def install_cache(source: Path, overwrite: bool):
        """Copy pre-existing cached programs to the correct location."""
        app.install_program_cache(path=source, overwrite=overwrite)

    return program


def _make_manage_CLI(app: BaseApp):
    """Generate the CLI for infrequent app management tasks."""

    @click.group()
    def manage():
        """Infrequent app management tasks.

        App config is not loaded.

        """
        pass

    @manage.command()
    @click.option(
        "--config-dir",
        help="The directory containing the config file to be reset.",
    )
    def reset_config(config_dir: str):
        """Reset the configuration file to defaults.

        This can be used if the current configuration file is invalid."""
        app.reset_config(config_dir)

    @manage.command()
    @click.option(
        "--config-dir",
        help="The directory containing the config file whose path is to be returned.",
    )
    def get_config_path(config_dir: str):
        """Print the config file path without loading the config.

        This can be used instead of `{app_name} open config --path` if the config file
        is invalid, because this command does not load the config.

        """
        click.echo(app.get_config_path(config_dir))

    @manage.command("clear-registry")
    def clear_registry():
        """Delete all submission registries without loading config or workflows.

        Includes legacy records and all machine names in the app's data directory.
        Workflow files and scheduler jobs are unaffected. Local IDs reset.
        """
        app.clear_registry()

    @manage.command("clear-known-subs")
    def clear_known_subs():
        """Delete all submission registries (deprecated; use clear-registry)."""
        app.clear_known_submissions_file()

    @manage.command("clear-temp-dir")
    def clear_runtime_dir():
        """Delete all files in the user runtime directory."""
        app.clear_user_runtime_dir()

    @manage.command("clear-cache")
    @click.option("--hostname", is_flag=True, default=False)
    def clear_cache(hostname: bool):
        """Delete the app cache directory."""
        if hostname:
            app.clear_user_cache_hostname_dir()
        else:
            app.clear_user_cache_dir()

    @manage.command("clear-data-cache")
    def clear_data_cache():
        """Delete the app demo data cache directory."""
        app.clear_data_cache_dir()

    @manage.command("clear-program-cache")
    def clear_program_cache():
        """Delete the app program cache directory."""
        app.clear_program_cache_dir()

    @manage.command()
    @click.option(
        "--exist-ok/--exist-not-ok",
        help="Whether to raise an exception if the file is already cached.",
        is_flag=True,
        default=True,
    )
    def cache_all(exist_ok: bool):
        """Cache all cacheable files: data files and programs."""
        app.cache_all(exist_ok=exist_ok)

    @manage.command()
    @click.option(
        "--exist-ok/--not-exist-ok",
        help=(
            "Whether to raise an exception if the file does not exist. False by default "
            "(i.e. do not raise if the file does not exist)."
        ),
        is_flag=True,
        default=False,
    )
    def recache_all(exist_ok: bool):
        """Cache all cacheable files: data files and programs."""
        app.recache_all(not_exist_ok=not exist_ok)

    @manage.command()
    @click.option(
        "--exist-ok/--not-exist-ok",
        help=(
            "Whether to raise an exception if the file does not exist. False by default "
            "(i.e. do not raise if the file does not exist)."
        ),
        is_flag=True,
        default=False,
    )
    def purge_all(exist_ok: bool):
        """Delete all cacheable files from the cache: data files and programs."""
        app.purge_all(not_exist_ok=not exist_ok)

    @manage.group("secrets")
    def secrets():
        """Add and remove secrets for third party services."""

    @secrets.command()
    @click.argument("key")
    def get(key: str):
        """Print the value of a secret."""
        click.echo(app.get_secret(key))

    @secrets.command()
    @click.argument("key")
    @click.argument("value")
    @click.option(
        "--overwrite",
        is_flag=True,
        default=False,
        help="Whether to change the value of an existing secret.",
    )
    def set(key: str, value: str, overwrite: bool):
        """Add a new secret or update the value of an existing secret."""
        app.set_secret(key, value, overwrite)

    @secrets.command()
    @click.argument("key")
    def delete(key: str):
        """Add a new secret or update the value of an existing secret."""
        app.delete_secret(key)

    @secrets.command("list")
    @click.option(
        "-v",
        "--values",
        is_flag=True,
        default=False,
        help="Whether to show secret values as well.",
    )
    def list_secrets(values: bool):
        """List available secrets."""
        app.print_secrets(include_values=values)

    return manage


def __parse_multi_int_arg(lst: str) -> int | list[int]:
    try:
        return int(lst)
    except ValueError:
        return [int(item) for item in lst.split(",")]


def _editable_options(function):
    function = click.option(
        "--wheel",
        "wheels",
        multiple=True,
        type=click.Path(exists=True, dir_okay=False, path_type=Path),
        help="Install a matching application/SDK candidate wheel; repeat for both packages.",
    )(function)
    return click.option(
        "--editable",
        multiple=True,
        type=click.Path(exists=True, file_okay=False, path_type=Path),
        help="Install a local Python project editable in UV or micromamba environments; repeat for multiple projects (mutable development mode).",
    )(function)


_python_check_timeout_option = click.option(
    "--timeout",
    "python_check_timeout",
    type=click.FloatRange(min=0, min_open=True),
    help=(
        "Seconds allowed for each UV or micromamba Python verification probe "
        f"(default: {DEFAULT_PYTHON_CHECK_TIMEOUT:g})."
    ),
)


@contextlib.contextmanager
def _provisioning_cli_output(
    app: BaseApp,
    root: Path | None,
    *,
    dry_run: bool,
    as_json: bool,
    show_log: bool,
    status: str,
) -> Iterator[tuple[str | None, Status | None]]:
    from hpcflow.sdk.environments.provisioners.base import capture_provisioning_output

    if dry_run:
        output = (
            contextlib.redirect_stdout(sys.stderr)
            if as_json
            else contextlib.nullcontext()
        )
        with output:
            yield None, None
        return

    managed = (
        root.expanduser().resolve()
        if root is not None
        else (app.user_data_dir / "provisioning")
    )
    log_dir = managed / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w+",
        encoding="utf-8",
        errors="replace",
        newline="\n",
        buffering=1,
        dir=log_dir,
        prefix="provision-",
        suffix=".log",
        delete=False,
    ) as log:
        progress: contextlib.AbstractContextManager[Status | None] = (
            contextlib.nullcontext()
        )
        stderr = sys.stderr
        if show_log:
            click.echo(f"Provisioning log ({log.name}):", err=True)
        elif not as_json:
            progress = Console(file=stderr).status(Text(status))
        with progress as active_status, capture_provisioning_output(
            log.file, echo=stderr if show_log else None
        ):
            yield log.name, active_status


def _print_provisioning_table(summary: list[dict[str, Any]]) -> None:
    table = Table(
        "Environment",
        "Specifiers",
        "Method",
        "Fingerprint",
        "Status",
        "Verified",
        box=box.SIMPLE,
        padding=(0, 1, 0, 0),
        pad_edge=False,
        show_edge=False,
    )
    table.columns[0].overflow = "fold"
    table.columns[1].overflow = "fold"
    table.columns[3].no_wrap = True
    for item in summary:
        specifiers = ", ".join(
            f"{key}={value}" for key, value in item["specifiers"].items()
        )
        verified = item.get("verified")
        table.add_row(
            Text(item["name"]),
            Text(specifiers or "-"),
            Text(item["method"]),
            item["fingerprint"],
            Text(item.get("status", "planned")),
            "-" if verified is None else "yes" if verified else "no",
        )
    Console().print(table)


def _print_provisioning_warnings(items: list[dict[str, Any]]) -> None:
    for item in items:
        for warning in item.get("warnings", ()):
            click.secho(f"Warning: {warning}", fg="yellow", err=True)


def _make_site_setup_CLI(app: BaseApp):
    @click.command("setup")
    @_editable_options
    @_python_check_timeout_option
    @click.argument("site")
    @click.option(
        "--profile",
        type=str,
        help=(
            "Use an explicit local or remote profile instead of the app's default site "
            "profile. Apps without a site profile directory use SITE.yaml from remote imports."
        ),
    )
    @click.option(
        "--var",
        "variables",
        nargs=2,
        multiple=True,
        help="Supply a profile or environment recipe variable as NAME VALUE; repeat as needed.",
    )
    @click.option(
        "--dry-run",
        is_flag=True,
        help="Resolve the plan without changing configuration or installing environments.",
    )
    @click.option(
        "--json", "as_json", is_flag=True, help="Print a machine-readable result."
    )
    @click.option("--show-log", is_flag=True, help="Stream the setup log to stderr.")
    @click.option(
        "--uv-executable",
        type=str,
        help="Use this UV executable instead of the pinned vendored default.",
    )
    @click.option(
        "--micromamba-executable",
        type=str,
        help="Use this micromamba executable instead of the pinned vendored default.",
    )
    @click.option(
        "--root",
        type=click.Path(path_type=Path),
        help="Persistent directory for provisioned environments, tools and caches.",
    )
    @click.option(
        "--replace",
        is_flag=True,
        help="Replace conflicting saved environment definitions after verification.",
    )
    @warn_on_validation_failure_option
    def setup(
        site,
        profile,
        variables,
        dry_run,
        as_json,
        show_log,
        uv_executable,
        micromamba_executable,
        root,
        replace,
        editable,
        wheels,
        python_check_timeout: float | None,
        warn_on_validation_failure: tuple[str, ...],
    ):
        """Configure a site and provision its selected environments and Python suite."""
        from hpcflow.sdk.environments import ProvisioningError

        if show_log and dry_run:
            raise click.UsageError("--show-log cannot be used with --dry-run.")
        heading = f"Setting up {app.name} for site {site}"
        log_path = None
        try:
            with _provisioning_cli_output(
                app,
                root,
                dry_run=dry_run,
                as_json=as_json,
                show_log=show_log,
                status=f"{heading}...",
            ) as (log_path, status):

                def update_progress(message: str) -> None:
                    if status is not None:
                        status.update(Text(message))

                result = app.setup_site(
                    site,
                    editable=editable,
                    wheels=wheels,
                    profile=profile,
                    variables=dict(variables),
                    dry_run=dry_run,
                    uv_executable=uv_executable,
                    micromamba_executable=micromamba_executable,
                    root=root,
                    replace=replace,
                    python_check_timeout=python_check_timeout,
                    warn_on_validation_failure=warn_on_validation_failure,
                    on_progress=update_progress if status is not None else None,
                )
        except (
            ProvisioningError,
            ValueError,
            OSError,
            RuntimeError,
            subprocess.SubprocessError,
        ) as exc:
            message = str(exc)
            if log_path is not None:
                message += f"\nSee log at {log_path} for details."
            raise click.ClickException(message) from exc
        environments = [
            {key: value for key, value in item.items() if key != "resolution"}
            for item in result["environments"]
        ]
        if as_json:
            if log_path is not None:
                click.echo(f"See log at {log_path} for details.", err=True)
            click.echo(json.dumps({**result, "environments": environments}, indent=2))
            return
        click.echo(
            f"Site setup plan: {site}" if dry_run else f"Site setup completed: {site}"
        )
        click.echo(f"Profile: {result['profile']}")
        site_revision = result.get("site_revision")
        if isinstance(site_revision, dict):
            revision = site_revision.get("reference")
            commit = site_revision.get("commit")
            if commit:
                dirty = " [dirty source]" if site_revision.get("dirty") else ""
                click.echo(f"Site revision: {revision} ({commit}){dirty}")
            else:
                click.echo(f"Site revision: {revision} (commit not resolved)")
        if log_path is not None:
            click.echo(f"See log at {log_path} for details.")
        if result["configuration_only"]:
            click.echo(
                "This site profile has no provisioning plan; only configuration is covered."
            )
        elif environments:
            _print_provisioning_table(environments)
        _print_provisioning_warnings(environments)

    return setup


def _make_env_CLI(app: BaseApp):
    """Generate the CLI for managing app environments."""

    @click.group()
    def env():
        """Configure execution environments."""
        pass

    @env.command("provision")
    @_editable_options
    @_python_check_timeout_option
    @click.argument("environment_names", nargs=-1)
    @click.option(
        "--source",
        default="builtin://catalogue.yaml",
        show_default=True,
        help="Catalogue or selection manifest (file, URL or builtin:// resource).",
    )
    @click.option(
        "--from-file",
        "from_file",
        type=str,
        help=(
            "Import environment definitions from this YAML file (path or URL) "
            "instead of a catalogue. Imported environments are external."
        ),
    )
    @click.option(
        "--all",
        "all_envs",
        is_flag=True,
        help="Provision every environment selected by the source.",
    )
    @click.option(
        "--all-python",
        is_flag=True,
        help=(
            "Provision every pure-Python environment selected by the source, sharing "
            "installations between environments with compatible locks so that the "
            "fewest installations are created."
        ),
    )
    @click.option(
        "--use-current",
        is_flag=True,
        help=(
            "Install the locked dependencies into the active virtual or conda "
            "environment and use it for the selected Python environments. With "
            "--all-python, environments whose locks conflict with it are provisioned "
            "in managed environments."
        ),
    )
    @click.option(
        "--show",
        "show_choices",
        is_flag=True,
        help="List provisionable choices without installing or checking tools.",
    )
    @click.option(
        "--info",
        "show_info",
        is_flag=True,
        help="Show provisioning storage and tool locations without installing anything.",
    )
    @click.option(
        "--remote",
        is_flag=True,
        help="Resolve the manifest in the app's remote import directory.",
    )
    @click.option(
        "-n",
        "--name",
        "names",
        multiple=True,
        help="Provision only these named environments.",
    )
    @click.option(
        "--specifier",
        "specifiers",
        nargs=2,
        multiple=True,
        help="Select a version/specifier; requires exactly one environment name.",
    )
    @click.option(
        "--method",
        type=str,
        help="Use this provisioning method, including application-registered methods.",
    )
    @click.option(
        "--with-method-specifier",
        is_flag=True,
        help="Save the selected provisioning method as an environment specifier.",
    )
    @click.option("--var", "variables", nargs=2, multiple=True)
    @click.option(
        "--in-place",
        is_flag=True,
        help=(
            "Use an existing file, such as a SIF, where it is instead of copying it "
            "into managed storage. The environment is then external: changes to the "
            "file are not tracked."
        ),
    )
    @click.option("--dry-run", is_flag=True)
    @click.option(
        "--json", "as_json", is_flag=True, help="Print a machine-readable result."
    )
    @click.option(
        "--show-log",
        is_flag=True,
        help="Stream the installer log to stderr while provisioning.",
    )
    @click.option("--uv-executable", type=str)
    @click.option("--micromamba-executable", type=str)
    @click.option("--root", type=click.Path(path_type=Path))
    @click.option("--replace", is_flag=True)
    @warn_on_validation_failure_option
    def provision(
        environment_names,
        all_envs,
        all_python,
        use_current,
        show_choices,
        show_info,
        source,
        from_file: str | None,
        remote,
        names,
        specifiers,
        method,
        with_method_specifier,
        variables,
        in_place: bool,
        dry_run: bool,
        as_json: bool,
        show_log: bool,
        uv_executable,
        micromamba_executable,
        root: Path | None,
        replace,
        editable,
        wheels,
        python_check_timeout: float | None,
        warn_on_validation_failure: tuple[str, ...],
    ) -> None:
        """Provision named environments using the built-in catalogue by default.

        Use --source for custom catalogues/selection manifests, or --from-file to
        import environment definitions from a YAML file. --all may require
        site-specific variables; it never silently skips missing requirements.
        """
        from hpcflow.sdk.environments import ProvisioningError

        names = tuple(dict.fromkeys((*environment_names, *names)))
        if from_file is not None:
            from hpcflow.sdk.environments.catalogue import from_file_source

            context = click.get_current_context()
            if context.get_parameter_source("source") not in (
                None,  # set by ctx.invoke from 'env import'
                ParameterSource.DEFAULT,
            ):
                raise click.UsageError("Choose --source or --from-file, not both.")
            source = from_file_source(app.resolve_import_path(from_file, remote=remote))
            remote = False
        if sum((all_envs, all_python, show_choices, show_info)) > 1:
            raise click.UsageError(
                "Choose only one of --all, --all-python, --show or --info."
            )
        if (all_envs or all_python) and names:
            raise click.UsageError(
                "Choose environment names, --all or --all-python, not more than one."
            )
        if use_current and (editable or wheels):
            raise click.UsageError(
                "--use-current uses the installed application; it cannot be combined "
                "with --editable or --wheel."
            )
        if show_info and (names or variables):
            raise click.UsageError(
                "--info describes storage; it does not select environments or variables."
            )
        if show_choices and as_json:
            raise click.UsageError("--json cannot be combined with --show.")
        if show_log and (dry_run or show_choices or show_info):
            raise click.UsageError(
                "--show-log is only available when applying a provisioning plan."
            )
        if (show_choices or show_info) and (
            specifiers
            or method
            or with_method_specifier
            or in_place
            or dry_run
            or uv_executable
            or micromamba_executable
            or replace
            or editable
            or wheels
            or use_current
            or python_check_timeout is not None
            or warn_on_validation_failure
        ):
            raise click.UsageError(
                "--show and --info cannot be combined with provisioning options."
            )
        if specifiers and len(names) != 1:
            raise click.BadParameter("--specifier requires exactly one environment name.")
        if len(dict(specifiers)) != len(specifiers):
            raise click.BadParameter("Each --specifier key may only be specified once.")
        if not names and not (all_envs or all_python or show_choices or show_info):
            if (
                specifiers
                or dry_run
                or replace
                or editable
                or wheels
                or method
                or with_method_specifier
                or in_place
                or show_log
                or python_check_timeout is not None
                or warn_on_validation_failure
            ):
                raise click.UsageError(
                    "Choose environment names, --all or --all-python; use --show to "
                    "list choices."
                )
            if use_current:
                raise click.UsageError(
                    "Choose environment names or --all-python to use the current "
                    "environment."
                )
            click.echo(click.get_current_context().get_help())
            return
        log_path: str | None = None
        try:
            if show_info:
                from hpcflow.sdk.environments.catalogue import provisioning_info

                click.echo(json.dumps(provisioning_info(app, root), indent=2))
                return
            if show_choices:
                from hpcflow.sdk.environments.catalogue import describe_catalogue

                rows = describe_catalogue(
                    app, source, names=names, variables=dict(variables), remote=remote
                )
                table = Table("Environment", "Specifiers", "Default", "Methods")
                table.columns[0].no_wrap = True
                table.columns[1].no_wrap = True
                table.columns[1].overflow = "fold"
                for row in rows:
                    methods = ", ".join(
                        method
                        + ("*" if method not in row["supported_methods"] else "")
                        + (
                            " (external)"
                            if method in row.get("external_methods", [])
                            else ""
                        )
                        for method in row["methods"]
                    )
                    table.add_row(
                        row["name"],
                        ", ".join(
                            [
                                *(
                                    f"{key}={value}"
                                    for key, value in row["specifiers"].items()
                                ),
                                *(
                                    f"{key}=<any>"
                                    for key in row.get("accept_specifiers", [])
                                ),
                            ]
                        )
                        or "-",
                        "yes" if row["default"] else "",
                        methods,
                    )
                Console().print(table)
                if any(
                    set(row["methods"]) - set(row["supported_methods"]) for row in rows
                ):
                    click.echo("* Method declared for another platform.")
                if any(row.get("external_methods") for row in rows):
                    click.echo(
                        "(external) Uses existing software in place; changes to it "
                        "are not tracked."
                    )
                return
            with _provisioning_cli_output(
                app,
                root,
                dry_run=dry_run,
                as_json=as_json,
                show_log=show_log,
                status="Provisioning environments...",
            ) as (log_path, _):
                result = app.provision_environments(
                    source,
                    editable=editable,
                    wheels=wheels,
                    remote=remote,
                    names=names,
                    requirements={names[0]: dict(specifiers)} if specifiers else None,
                    method=method,
                    with_method_specifier=with_method_specifier,
                    variables=dict(variables),
                    in_place=in_place,
                    dry_run=dry_run,
                    uv_executable=uv_executable,
                    micromamba_executable=micromamba_executable,
                    root=root,
                    replace=replace,
                    python_only=all_python,
                    use_current=use_current,
                    python_check_timeout=python_check_timeout,
                    warn_on_validation_failure=warn_on_validation_failure,
                )
        except (
            ProvisioningError,
            ValueError,
            OSError,
            RuntimeError,
            subprocess.SubprocessError,
        ) as exc:
            message = str(exc)
            if log_path is not None:
                message += f"\nSee log at {log_path} for details."
            raise click.ClickException(message) from exc
        summary = [
            {key: value for key, value in item.items() if key != "resolution"}
            for item in result
        ]
        if as_json:
            if log_path is not None:
                click.echo(f"See log at {log_path} for details.", err=True)
            click.echo(json.dumps(summary, indent=2))
            return
        if not summary:
            click.echo("No environments selected.")
            if log_path is not None:
                click.echo(f"See log at {log_path} for details.")
            return
        if dry_run:
            click.echo("Provisioning plan:")
        else:
            count = len(summary)
            noun = "environment" if count == 1 else "environments"
            click.echo(f"Provisioning completed successfully for {count} {noun}.")
            click.echo(f"See log at {log_path} for details.")

        _print_provisioning_table(summary)
        _print_provisioning_warnings(summary)

    @env.command("status")
    @click.option(
        "--json", "as_json", is_flag=True, help="Print a machine-readable result."
    )
    def environment_status(as_json):
        """Report whether provisioned application environments match this version."""
        from hpcflow.sdk.environments import environment_status as get_environment_status

        try:
            results = get_environment_status(app)
        except (OSError, ValueError) as exc:
            raise click.ClickException(str(exc)) from exc
        if as_json:
            click.echo(json.dumps(results, indent=2))
            return
        if not results:
            click.echo("No application-verified provisioned environments found.")
            return
        for item in results:
            specifiers = ", ".join(
                f"{key}={value}" for key, value in sorted(item["specifiers"].items())
            )
            label = (
                f'{item["environment"]} [{specifiers}]'
                if specifiers
                else item["environment"]
            )
            if item["status"] == "external":
                click.echo(f"external: {label} ({item['note']})")
                continue
            installed = item["installed_versions"]
            current = item["current_versions"]
            versions = "; ".join(
                (
                    f"{label} {installed[key]}"
                    if installed[key] == current[key]
                    else f"{label} {installed[key] or 'unknown'} -> {current[key]}"
                )
                for key, label in (
                    ("application", app.package_name),
                    ("hpcflow", "hpcflow"),
                )
            )
            click.echo(f'{item["status"]}: {label} ({versions})')
            if item["reprovision_command"]:
                click.echo(f'  Reprovision: {item["reprovision_command"]}')
                click.echo(f'  Note: {item["note"]}')

    @env.command("clean")
    @click.option("--root", type=click.Path(path_type=Path))
    @click.option(
        "--apply",
        "apply_changes",
        is_flag=True,
        help="Delete unreferenced installations; without this option, only preview.",
    )
    @click.option(
        "--json", "as_json", is_flag=True, help="Print a machine-readable result."
    )
    def clean_environments(root, apply_changes, as_json):
        """Preview or remove unreferenced managed installations in one provisioning root."""
        from hpcflow.sdk.environments import clean_installations

        try:
            result = clean_installations(app, root, apply=apply_changes)
        except (OSError, RuntimeError, ValueError) as exc:
            raise click.ClickException(str(exc)) from exc
        if as_json:
            click.echo(
                json.dumps(
                    {"mode": "applied" if apply_changes else "preview", **result},
                    indent=2,
                )
            )
            return
        for heading, key in (
            ("Would remove", "would_remove"),
            ("Removed", "removed"),
            ("Retained (registered)", "retained"),
        ):
            if result[key]:
                click.echo(f"{heading}:")
                for path in result[key]:
                    click.echo(f"  {path}")
        if not (result["would_remove"] or result["removed"]):
            click.echo("No unreferenced installations found.")
        elif result["would_remove"]:
            root_arg = f" --root {root}" if root is not None else ""
            click.echo(
                f"Preview only; run `{app.package_name} env clean{root_arg} --apply` "
                "to remove."
            )

    env_method_option = click.option("--method", help="Select by provisioning method.")

    @env.command("list")
    @env_method_option
    @click.option("--show-label", is_flag=True, help="Show environment setup labels.")
    @click.option("--show-site", is_flag=True, help="Show environment site metadata.")
    @click.option(
        "--show-source", is_flag=True, help="Show the source for each environment."
    )
    def list_envs(
        show_source: bool, show_label: bool, show_site: bool, method: str | None
    ) -> None:
        """List available environments."""
        app.print_envs(
            include_source=show_source,
            include_label=show_label,
            include_site=show_site,
            method=method,
        )

    def select_single_environment(
        id: int | None,
        name: str | None,
        label: str | None,
        specifier: tuple[tuple[str, str], ...],
        method: str | None,
    ) -> Environment:
        from hpcflow.sdk.core.object_list import ObjectListMultipleMatchError

        specs = dict(specifier)
        if len(specs) != len(specifier):
            raise click.BadParameter("Each --specifier key may only be specified once.")
        if name is not None and {"name", "access_attribute_value"} & specs.keys():
            raise click.BadParameter("Choose the environment name with --name.")
        try:
            environments = app._get_envs(
                id=id, name=name, label=label, specifiers=specs, method=method
            )
        except ObjectListMultipleMatchError as exc:
            raise click.ClickException(
                f"{exc} Select an environment with --specifier or its ID from `env list`."
            ) from exc
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc
        selector = f"method {method!r}" if method is not None else f"label {label!r}"
        if not environments:
            raise click.ClickException(
                f"No environment matches {selector} and specifiers {specs!r}. "
                "Use `env list` to see available environments."
            )
        if len(environments) > 1:
            raise click.ClickException(
                f"The selected {selector} matches more than one environment. "
                "Select an environment by ID or name."
            )
        return environments[0]

    @env.command("repl")
    @env_method_option
    @click.argument("id", type=int, required=False)
    @click.option("-n", "--name", help="Name of a registered environment.")
    @click.option("-l", "--label", help="Setup label of a registered environment.")
    @click.option(
        "-s",
        "--specifier",
        nargs=2,
        multiple=True,
        help="Select a variant by key and value.",
    )
    @click.pass_context
    def environment_repl(
        ctx: click.Context,
        id: int | None,
        name: str | None,
        label: str | None,
        specifier: tuple[tuple[str, str], ...],
        method: str | None,
    ) -> None:
        """Open the interactive interpreter for a single environment.

        Use an ID from `env list`, --name, --label, or --method.
        """
        from hpcflow.sdk.utils.envs import run_environment_repl

        environment = select_single_environment(id, name, label, specifier, method)
        try:
            code = run_environment_repl(app, environment)
        except (OSError, ValueError) as exc:
            raise click.ClickException(
                f"Could not launch REPL for {environment.name!r}: {exc}"
            ) from exc
        ctx.exit(128 - code if code < 0 else code)

    @env.command("shell")
    @env_method_option
    @click.argument("id", type=int, required=False)
    @click.option("-n", "--name", help="Name of a registered environment.")
    @click.option("-l", "--label", help="Setup label of a registered environment.")
    @click.option(
        "-s",
        "--specifier",
        nargs=2,
        multiple=True,
        help="Select a variant by key and value.",
    )
    @click.pass_context
    def environment_shell(
        ctx: click.Context,
        id: int | None,
        name: str | None,
        label: str | None,
        specifier: tuple[tuple[str, str], ...],
        method: str | None,
    ) -> None:
        """Open an interactive shell with the environment's setup applied."""
        from hpcflow.sdk.utils.envs import run_environment_shell

        environment = select_single_environment(id, name, label, specifier, method)
        try:
            code = run_environment_shell(app, environment)
        except (OSError, ValueError) as exc:
            raise click.ClickException(
                f"Could not open a shell for {environment.name!r}: {exc}"
            ) from exc
        ctx.exit(128 - code if code < 0 else code)

    @env.command("show")
    @env_method_option
    @click.argument("id", required=False)
    @click.option("-n", "--name")
    @click.option("-l", "--label")
    @click.option("-s", "--specifier", nargs=2, multiple=True)
    def show_env(
        id: str | None,
        name: str | None,
        label: str | None,
        specifier: tuple[tuple[str, str], ...],
        method: str | None,
    ):
        """Show an environment definition."""
        app.show_env(
            id=__parse_multi_int_arg(id) if id else None,
            name=name,
            label=label,
            method=method,
            specifiers={k: v for (k, v) in specifier},
        )

    @env.command("info")
    @env_method_option
    @click.argument("attribute")
    @click.argument("id", required=False)
    @click.option("-n", "--name")
    @click.option("-l", "--label")
    @click.option("-s", "--specifier", nargs=2, multiple=True)
    def env_info(
        attribute: str,
        id: str | None,
        name: str | None,
        label: str | None,
        specifier: tuple[tuple[str, str], ...],
        method: str | None,
    ):
        """Retrieve the value of an environment attribute. If multiple environments match,
        then the attribute values will appear on newlines."""
        info = app.get_env_info(
            id=__parse_multi_int_arg(id) if id else None,
            name=name,
            label=label,
            method=method,
            specifiers={k: v for (k, v) in specifier},
            attribute=attribute,
        )
        click.echo("\n".join(str(i) for i in info))

    @env.command("add")
    @click.argument("name")
    @click.option("--use-current", is_flag=True, default=False)
    @click.option("--setup", type=click.STRING, multiple=True)
    @env_add_source_file_opt
    @env_add_source_file_name_opt
    @env_add_replace_opt
    def add_env(
        name: str,
        use_current: bool,
        setup: tuple[str],
        env_source_file: Path | None,
        file_name: str,
        replace: bool,
    ):
        """Add a simple environment definition."""
        app.add_env(
            name=name,
            setup=setup,
            use_current=use_current,
            env_source_file=env_source_file,
            file_name=file_name,
            replace=replace,
        )

    @env.command(
        "import",
        deprecated="Use 'env provision NAME --from-file FILE_PATH' instead.",
    )
    @click.argument("file_path")
    @click.option(
        "--remote",
        is_flag=True,
        help="Import a path relative to the app's remote import directory.",
    )
    @click.option(
        "-n", "--name", required=True, help="Name of the environment to import."
    )
    @click.option(
        "-s",
        "--specifier",
        nargs=2,
        multiple=True,
        help="Specifier key and value used to select the environment. May be repeated.",
    )
    @click.option(
        "-v",
        "--var",
        "variables",
        nargs=2,
        multiple=True,
        help="Variable name and value to substitute in the selected environment.",
    )
    @env_add_replace_opt
    @click.pass_context
    def import_env(
        ctx: click.Context,
        file_path: str,
        name: str,
        specifier: tuple[tuple[str, str], ...],
        variables: tuple[tuple[str, str], ...],
        replace: bool,
        remote: bool,
    ):
        """Import an environment definition from a local or remote YAML file.

        Equivalent to 'env provision NAME --from-file FILE_PATH'.
        """
        for option_name, option_values in (
            ("--specifier", specifier),
            ("--var", variables),
        ):
            keys = [key for key, _ in option_values]
            if len(keys) != len(set(keys)):
                raise click.BadParameter(
                    f"Each {option_name} key may only be specified once."
                )
        ctx.invoke(
            provision,
            environment_names=(name,),
            from_file=file_path,
            remote=remote,
            specifiers=specifier,
            variables=variables,
            replace=replace,
        )

    @env.command("remove")
    @env_method_option
    @click.argument("id", required=False)
    @click.option("-n", "--name")
    @click.option("-l", "--label")
    @click.option("-s", "--specifier", nargs=2, multiple=True)
    @click.option(
        "--all",
        "all_envs",
        is_flag=True,
        help="Remove all definitions stored in the active app config directory.",
    )
    def remove_env(
        id: str | None,
        name: str | None,
        label: str | None,
        specifier: tuple[tuple[str, str], ...],
        all_envs: bool,
        method: str | None,
    ):
        """Remove environment definitions without uninstalling software."""
        if all_envs:
            if any(value is not None for value in (id, name, label, method)) or specifier:
                raise click.UsageError(
                    "--all cannot be combined with ID, --name, --label, --method, "
                    "or --specifier."
                )

            def confirm(sources: list[Path]) -> None:
                click.echo("Environment definition files to clear:")
                for path in sources:
                    click.echo(f"  {path}")
                click.confirm(
                    "Remove all definitions from these files? "
                    "Installed software will not be removed.",
                    abort=True,
                )

            app._remove_all_local_envs(confirm)
            return

        id_ = __parse_multi_int_arg(id) if id else None
        app.remove_env(
            id=id_,
            name=name,
            specifiers={k: v for (k, v) in specifier},
            label=label,
            method=method,
        )

    @env.group("setup")
    @click.option("--env-source-file", type=click.STRING)
    def setup_env(
        env_source_file: str | None = None,
    ):
        """Setup one or more environments according to some sensible grouping."""

    @setup_env.command()
    @click.option(
        "-n",
        "--name",
        multiple=True,
        help=(
            "Also set up these additional named environments with a "
            "`python_script` executable."
        ),
    )
    @click.option(
        "--use-current/--no-use-current",
        is_flag=True,
        default=True,
        help=(
            "Use the currently active conda-like or Python virtual environment to add a "
            "`python_script` executable to the environment."
        ),
    )
    @env_add_source_file_opt
    @env_add_source_file_name_opt
    @env_add_replace_opt
    def python(
        name: list[str],
        use_current: bool,
        env_source_file: Path | None,
        file_name: str,
        replace: bool,
    ):
        """Configure environments with `python_script` and `repl` executables."""
        app.env_configure_python(
            names=name,
            use_current=use_current,
            save=True,
            env_source_file=env_source_file,
            file_name=file_name,
            replace=replace,
        )

    @env.group("check")
    def check_env():
        """Verify execution using configured environments on this machine."""

    @check_env.command("python")
    @click.option(
        "-n",
        "--name",
        default=app.canonical_environment_name("python_env"),
        show_default=True,
    )
    @click.option("-s", "--specifier", nargs=2, multiple=True)
    @click.option("--shell", type=click.Choice(["bash", "powershell"]))
    @click.option(
        "--import",
        "modules",
        multiple=True,
        help="An additional Python module to import.",
    )
    @click.option(
        "--timeout",
        type=click.FloatRange(min=0, min_open=True),
        default=DEFAULT_PYTHON_CHECK_TIMEOUT,
        show_default=True,
    )
    @click.option(
        "--json", "as_json", is_flag=True, help="Print a machine-readable result."
    )
    def check_python(name, specifier, shell, modules, timeout, as_json):
        """Check Python and application imports through the environment's shell.

        Runs the configured setup commands locally; no batch job is submitted.
        """
        from dataclasses import asdict
        from hpcflow.sdk.environment_checks import PythonEnvironmentCheckError

        if len({key for key, _ in specifier}) != len(specifier):
            raise click.BadParameter("Each --specifier key may only be specified once.")
        try:
            result = app.check_python_env(
                name,
                specifiers=dict(specifier),
                shell=shell,
                modules=modules,
                timeout=timeout,
            )
        except (PythonEnvironmentCheckError, ValueError, KeyError) as exc:
            raise click.ClickException(str(exc)) from exc
        if as_json:
            click.echo(json.dumps(asdict(result)))
        else:
            click.echo(
                f"Python environment {result.environment!r} passed (local {result.shell})."
            )
            click.echo(f"Python {result.python_version}: {result.python_executable}")
            if result.source:
                click.echo(f"Environment definition: {result.source}")
            click.echo(
                f"{app.name} {result.application_version}: {result.application_path}"
            )
            if result.imports:
                click.echo("Additional imports: " + ", ".join(result.imports))

    return env, setup_env


def make_cli(app: BaseApp):
    """Generate the root CLI for the app."""

    colorama_init(autoreset=True)

    def run_time_info_callback(ctx: click.Context, param, value: bool):
        app.run_time_info.from_CLI = True
        if not value or ctx.resilient_parsing:
            return
        app.run_time_info.show()
        ctx.exit()

    @click.group(name=app.name)
    @click.version_option(
        version=app.version,
        package_name=app.name,
        prog_name=app.name,
        help=f"Show the version of {app.name} and exit.",
    )
    @click.version_option(
        __version__,
        "--hpcflow-version",
        help="Show the version of hpcflow and exit.",
        package_name="hpcflow",
        prog_name=_app_name,
    )
    @click.help_option()
    @click.option(
        "--run-time-info",
        help="Print run-time information!",
        is_flag=True,
        is_eager=True,
        expose_value=False,
        callback=run_time_info_callback,
    )
    @click.option("--config-dir", help="Set the configuration directory.")
    @click.option("--config-key", help="Set the configuration invocation key.")
    @click.option(
        "--with-config",
        help=(
            "Override a config item in the config file. Keys can be dot-delimited. "
            "JSON-like values are supported if prefixed with `json:`. When using "
            "POSIX shells, format JSON strings with double quotes, like this: "
            f'`{app.package_name} --with-config key \'json:{{"name": "alice"}}\'`. When '
            f"using Powershell, format JSON strings with backslash-double-quotes, like "
            f'this: `{app.package_name} --with-config \'json:{{\\"name\\": \\"alice\\"}}\'`'
        ),
        nargs=2,
        multiple=True,
    )
    @timeit_opt
    @click.option(
        "--timeit-file",
        help=(
            "Time function pathways as the code executes and write out a summary at the "
            "end to a text file given by this file path. Only functions decorated by "
            "`TimeIt.decorator` are included."
        ),
    )
    @click.option(
        "--std-stream",
        help="File to redirect standard output and error to, and to print exceptions to.",
    )
    @click.pass_context
    def new_CLI(
        ctx: click.Context,
        config_dir,
        config_key,
        with_config,
        timeit,
        timeit_file,
        std_stream: str,
    ):
        ctx.ensure_object(dict)

        app_caps = app.package_name.upper()
        if launch_start := os.environ.get(f"{app_caps}_APP_LAUNCH_START"):
            start_time = datetime.fromisoformat(launch_start.replace("Z", "+00:00"))
            app_launch_time = (datetime.now(timezone.utc) - start_time).total_seconds()
            os.environ[f"{app_caps}_APP_LAUNCH_TIME"] = str(app_launch_time)

        if std_stream:
            ctx.with_resource(redirect_std_to_file_click(std_stream))

        app.run_time_info.from_CLI = True
        TimeIt.active = timeit or timeit_file
        TimeIt.file_path = timeit_file
        if TimeIt.active:
            TimeIt.CLI_start = time.perf_counter()
            if launch_start:
                TimeIt.app_launch_time = app_launch_time

        if ctx.invoked_subcommand != "manage":
            # load the config
            overrides = {kv[0]: kv[1] for kv in with_config}
            try:
                app.load_config(
                    config_dir=config_dir,
                    config_key=config_key,
                    overrides=overrides,
                )
            except ConfigError as err:
                click.echo(f"{colored(err.__class__.__name__, 'red')}: {err}")
                ctx.exit(1)

    @new_CLI.result_callback()
    def post_execution(*args, **kwargs):
        if TimeIt.active:
            TimeIt.CLI_end = time.perf_counter()
            if (orchestration_time := TimeIt.get_orchestration_time()) is not None and (
                run_port := os.environ.get(f"{app.package_name.upper()}_RUN_PORT")
            ):
                # send child process orchestration time back to the main process:
                Executor.send_timeit(
                    hostname="localhost",
                    port_number=int(run_port),
                    orchestration_time=orchestration_time,
                )

            TimeIt.summarise_string()

    new_CLI.context_class = ErrorPropagatingClickContext

    _click_main = new_CLI.main

    def main_with_command_line(args=None, *main_args, **main_kwargs):
        # record the command line so it can be saved in the creation info of workflows:
        cli_args = sys.argv[1:] if args is None else args
        app.run_time_info.cli_args = [str(i) for i in cli_args]
        try:
            return _click_main(args, *main_args, **main_kwargs)
        finally:
            app.run_time_info.cli_args = None

    new_CLI.main = main_with_command_line  # type: ignore[method-assign]

    new_CLI.__doc__ = app.description

    env_CLI, setup_env_CLI = _make_env_CLI(app)
    new_CLI.add_command(env_CLI)
    new_CLI.add_command(_make_site_setup_CLI(app))
    new_CLI.add_command(get_config_CLI(app))
    new_CLI.add_command(get_demo_software_CLI(app))
    new_CLI.add_command(get_demo_workflow_CLI(app))
    new_CLI.add_command(get_helper_CLI(app))
    new_CLI.add_command(_make_data_CLI(app))
    new_CLI.add_command(_make_program_CLI(app))
    new_CLI.add_command(_make_manage_CLI(app))
    new_CLI.add_command(_make_workflow_CLI(app))
    new_CLI.add_command(_make_submission_CLI(app))
    new_CLI.add_command(_make_internal_CLI(app))
    new_CLI.add_command(_make_template_components_CLI(app))
    new_CLI.add_command(_make_show_CLI(app))
    new_CLI.add_command(_make_unregister_CLI(app))
    new_CLI.add_command(_make_open_CLI(app))
    new_CLI.add_command(_make_cancel_CLI(app))
    new_CLI.add_command(_make_zip_CLI(app))
    new_CLI.add_command(_make_unzip_CLI(app))
    new_CLI.add_command(_make_rechunk_CLI(app))

    for cli_cmd in _make_API_CLI(app):
        new_CLI.add_command(cli_cmd)

    # we return the env setup CLI so we can add more commands to it in downstream apps:
    return new_CLI, setup_env_CLI
