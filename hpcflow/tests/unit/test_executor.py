import asyncio
import os
import sys
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
import psutil

import pytest_asyncio
import zmq
import zmq.asyncio

from hpcflow.app import app as hf
from hpcflow.sdk.core import ABORT_EXIT_CODE, NO_COMMANDS_EXIT_CODE
from hpcflow.sdk.core.enums import EARStatus
from hpcflow.sdk.core.errors import UnsetParameterDataError
from hpcflow.sdk.execution.jobscript_executor import (
    FinalizedRun,
    JobscriptAction,
    JobscriptRun,
    JobscriptRunResult,
)
from hpcflow.sdk.execution.protocol import (
    AbortRequest,
    ErrorResponse,
    InvalidRequestError,
    JobscriptRequest,
    OkResponse,
    PingRequest,
    RunStatus,
    StatusRequest,
    StatusResponse,
    TimeItRequest,
)
from hpcflow.sdk.execution.script_worker.executor import ScriptWorkerExecutor
from hpcflow.sdk.execution.script_worker.run import ScriptWorkerRun
from hpcflow.sdk.execution.script_worker.protocol import (
    ExecuteScriptRequest,
    ScriptExecutionResult,
)


@pytest.mark.asyncio
async def test_script_worker_start_passes_command_and_environment(monkeypatch):
    process = Mock()
    process.returncode = None
    process.wait = AsyncMock(return_value=0)
    spawn = AsyncMock(return_value=process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(
        psutil, "Process", Mock(return_value=Mock(children=Mock(return_value=[])))
    )
    cmd = ["python", "worker.py"]
    env = {"WORKER_ENV": "one"}
    worker = ScriptWorkerExecutor(cmd, env)

    assert not worker.is_running
    await worker.start()
    assert worker.is_running
    spawn.assert_awaited_once_with(*cmd, env=env)
    with pytest.raises(RuntimeError, match="already running"):
        await worker.start()
    await worker.stop()
    process.terminate.assert_called_once()
    process.wait.assert_awaited_once()
    assert not worker.is_running


@pytest.mark.asyncio
async def test_worker_run_aborted_before_start_keeps_idle_worker():
    client = Mock()
    client.start = AsyncMock()
    client.execute = AsyncMock()
    client.abort = AsyncMock()
    invocation = ScriptWorkerRun(client, ExecuteScriptRequest(0, 0, 0, 0), {})
    invocation.abort()
    assert await invocation.run() == ABORT_EXIT_CODE
    client.start.assert_not_awaited()
    client.execute.assert_not_awaited()
    client.abort.assert_not_awaited()


@pytest.mark.asyncio
async def test_worker_run_surfaces_abort_cleanup_failure():
    client = Mock()
    client.worker.is_running = True
    entered = asyncio.Event()

    async def execute(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    client.execute = execute
    client.abort = AsyncMock(side_effect=RuntimeError("worker cleanup failed"))
    invocation = ScriptWorkerRun(client, ExecuteScriptRequest(0, 0, 0, 0), {})
    task = asyncio.create_task(invocation.run())
    await entered.wait()
    invocation.abort()
    with pytest.raises(RuntimeError, match="worker cleanup failed"):
        await task


@pytest.mark.asyncio
@pytest.mark.parametrize("finish_start_on_abort", [False, True])
async def test_worker_run_abort_during_startup_never_executes(finish_start_on_abort):
    client = Mock()
    client.worker.is_running = False
    entered = asyncio.Event()
    stopped = asyncio.Event()

    async def start():
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if not finish_start_on_abort:
                raise
        finally:
            stopped.set()

    client.start = start
    client.execute = AsyncMock()
    client.abort = AsyncMock()
    invocation = ScriptWorkerRun(client, ExecuteScriptRequest(0, 0, 0, 0), {})
    task = asyncio.create_task(invocation.run())
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        invocation.abort()
        assert await asyncio.wait_for(task, timeout=5) == ABORT_EXIT_CODE
        assert stopped.is_set()
        client.execute.assert_not_awaited()
        client.abort.assert_awaited_once()
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_code", [0, 1, ABORT_EXIT_CODE])
async def test_worker_run_completed_result_wins_simultaneous_abort(exit_code):
    client = Mock()
    client.worker.is_running = True
    client.abort = AsyncMock()
    invocation = ScriptWorkerRun(client, ExecuteScriptRequest(0, 0, 0, 0), {})

    async def execute(*args, **kwargs):
        invocation.abort()
        return ScriptExecutionResult(0, 0, 0, 0, exit_code, 0.25, 0.5)

    client.execute = AsyncMock(side_effect=execute)
    assert await asyncio.wait_for(invocation.run(), timeout=5) == exit_code
    assert invocation.return_code == exit_code
    assert invocation.child_work_times == [0.25]
    assert invocation.child_orchestration_times == [0.5]
    client.execute.assert_awaited_once()
    client.abort.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("array_idx", [None, 2])
async def test_worker_cleanup_failure_does_not_skip_jobscript_cleanup(
    monkeypatch, array_idx
):
    executor = hf.JobscriptExecutor.__new__(hf.JobscriptExecutor)
    executor.workflow = MagicMock()
    executor.jobscript = Mock(all_EAR_IDs=[])
    executor.submission_idx = 0
    executor.jobscript_idx = 0
    executor.array_idx = array_idx
    executor.jobscript_std = Mock()
    completion = Mock()
    monkeypatch.setattr(
        hf.JobscriptExecutor, "completion", property(lambda _: completion)
    )
    monkeypatch.setattr(executor, "_start_server", AsyncMock())
    stop_server = AsyncMock()
    monkeypatch.setattr(executor, "_stop_server", stop_server)
    notify = AsyncMock()
    monkeypatch.setattr(executor, "_notify_waiters", notify)
    monkeypatch.setattr(executor, "_iter_actions", lambda: iter(()))

    release = asyncio.Event()
    entered = asyncio.Event()
    stopped = asyncio.Event()

    async def stop_second():
        entered.set()
        await release.wait()
        stopped.set()

    first = Mock(stop=AsyncMock(side_effect=RuntimeError("worker cleanup failed")))
    second = Mock(stop=AsyncMock(side_effect=stop_second))
    executor.script_workers = {"first": first, "second": second}
    task = asyncio.create_task(executor._execute())
    await entered.wait()
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(RuntimeError, match="worker cleanup failed"):
        await task
    assert stopped.is_set()
    assert executor.script_workers == {"first": first}
    stop_server.assert_awaited_once()
    assert executor.jobscript_std is None
    if array_idx is None:
        completion.mark_complete.assert_called_once()
    else:
        completion.mark_array_item_complete.assert_called_once_with(array_idx)
    notify.assert_awaited_once()


@pytest.mark.asyncio
async def test_jobscript_cancellation_waits_for_worker_and_completion_cleanup(
    monkeypatch,
):
    executor = hf.JobscriptExecutor.__new__(hf.JobscriptExecutor)
    executor.workflow = MagicMock()
    executor.jobscript = Mock(all_EAR_IDs=[])
    executor.submission_idx = 0
    executor.jobscript_idx = 0
    executor.array_idx = None
    executor.jobscript_std = Mock()
    completion = Mock()
    monkeypatch.setattr(
        hf.JobscriptExecutor, "completion", property(lambda _: completion)
    )
    monkeypatch.setattr(executor, "_start_server", AsyncMock())
    stop_server = AsyncMock()
    monkeypatch.setattr(executor, "_stop_server", stop_server)
    notify = AsyncMock()
    monkeypatch.setattr(executor, "_notify_waiters", notify)
    monkeypatch.setattr(executor, "_iter_actions", lambda: iter((Mock(),)))
    action_entered = asyncio.Event()

    async def execute_action(action):
        action_entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(executor, "_execute_action", execute_action)
    stop_entered = asyncio.Event()
    release = asyncio.Event()

    async def stop_worker():
        stop_entered.set()
        await release.wait()

    worker = Mock(stop=AsyncMock(side_effect=stop_worker))
    executor.script_workers = {"worker": worker}
    task = asyncio.create_task(executor._execute())
    await action_entered.wait()
    task.cancel()
    await stop_entered.wait()
    task.cancel()
    await asyncio.sleep(0)
    pending_until_reaped = not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert pending_until_reaped
    assert executor.script_workers == {}
    stop_server.assert_awaited_once()
    completion.mark_complete.assert_called_once()
    notify.assert_awaited_once()


@pytest.mark.asyncio
async def test_all_worker_cleanup_errors_are_logged_and_first_is_raised(caplog):
    executor = hf.JobscriptExecutor.__new__(hf.JobscriptExecutor)
    first_error = RuntimeError("first failure")
    second_error = RuntimeError("second failure")
    first = Mock(stop=AsyncMock(side_effect=first_error))
    second = Mock(stop=AsyncMock(side_effect=second_error))
    third = Mock(stop=AsyncMock())
    executor.script_workers = {"one": first, "two": second, "three": third}
    with caplog.at_level("ERROR", logger=executor.logger.name):
        with pytest.raises(RuntimeError, match="first failure") as caught:
            await executor._stop_script_workers()
    assert caught.value is first_error
    for worker in (first, second, third):
        worker.stop.assert_awaited_once()
    assert executor.script_workers == {"one": first, "two": second}
    assert "first failure" in caplog.text
    assert "second failure" in caplog.text


@pytest.mark.asyncio
async def test_finish_action_commits_before_cleanup_and_notification(
    tmp_path, monkeypatch
):
    events = []
    workflow = MagicMock()
    workflow.batch_update.return_value.__exit__.side_effect = lambda *args: events.append(
        "commit"
    )
    workflow._store.set_run_ends.side_effect = lambda runs: events.append("set_run_ends")
    workflow._clean_up_execute_dirs.side_effect = lambda *args: events.append("cleanup")
    run = Mock()
    executor = hf.JobscriptExecutor.__new__(hf.JobscriptExecutor)
    executor.workflow = workflow
    executor.runs = {7: run}
    js_run = JobscriptRun(0, 7, tmp_path / "run.std", None)
    finalized = FinalizedRun(7, tmp_path, 0, True)
    monkeypatch.setattr(executor, "_finalize_run", Mock(return_value=(finalized, {})))
    state = Mock()
    state.complete.side_effect = lambda run_id, event: events.append(event.value) or (
        "waiter",
    )
    monkeypatch.setattr(
        hf.JobscriptExecutor, "run_wait_state", property(lambda self: state)
    )
    notify = AsyncMock(side_effect=lambda ids: events.append("notify"))
    monkeypatch.setattr(executor, "_notify_waiters", notify)

    skips = await executor._finish_action(
        JobscriptAction(0, 0, (0, 0, 0), (js_run,)),
        (JobscriptRunResult(js_run, 0),),
    )

    assert skips == {}
    workflow._store.set_run_ends.assert_called_once_with([finalized])
    workflow._clean_up_execute_dirs.assert_called_once_with(run, True)
    notify.assert_awaited_once_with(("waiter",))
    assert events == ["set_run_ends", "commit", "cleanup", "end", "start", "notify"]


@pytest.mark.asyncio
@pytest.mark.parametrize("metadata", ["none", "template", "output_files"])
async def test_unset_preparation_does_not_dispatch_worker(
    tmp_path, monkeypatch, caplog, metadata
):
    executor = hf.JobscriptExecutor.__new__(hf.JobscriptExecutor)
    run = Mock(id_=7, status=EARStatus.submitted, skip=False)
    run.get_run_std_preamble.return_value = "Run 7\n"
    run.prepare_directory.return_value = None
    run.action.supports_script_worker = True
    run.action.jinja_template = metadata == "template"
    run.action.output_files = [Mock()] if metadata == "output_files" else []
    run.get_script_worker_args.return_value.shell_name = "powershell"
    executor.runs = {7: run}
    executor.jobscript_idx = 0
    executor.jobscript_server = Mock(port_number=12345)
    executor.enable_script_workers = True
    worker = Mock()
    executor.script_workers = {"worker": worker}
    monkeypatch.setattr(executor, "_apply_group_task_conditions", Mock(return_value=True))
    monkeypatch.setattr(
        executor,
        "_prepare_run_files",
        Mock(side_effect=UnsetParameterDataError("inputs.p1", "inputs.p1")),
    )
    start = AsyncMock()
    dispatch = AsyncMock()
    monkeypatch.setattr(executor, "set_run_start", start)
    monkeypatch.setattr(executor, "_execute_script_run", dispatch)
    js_run = JobscriptRun(0, 7, tmp_path / "run.std", None)
    action = JobscriptAction(0, 0, (0, 0, 0), (js_run,))

    result = await executor._execute_run_inner(action, js_run, None)

    assert result.exit_code == NO_COMMANDS_EXIT_CODE
    assert not result.skipped
    start.assert_awaited_once_with(7, None, port_number=12345)
    dispatch.assert_not_awaited()
    worker.stop.assert_not_called()
    assert executor.script_workers == {"worker": worker}
    run_std = js_run.run_std_path.read_text(encoding="utf-8")
    assert "Could not prepare run 7" in run_std
    assert "inputs.p1" in run_std
    assert "Could not prepare run 7" in caplog.text


@pytest.mark.asyncio
async def test_executor_success():
    executor = hf.RunExecutor._from_noop_cmd()
    return_code = await executor.run()

    assert return_code == 0
    assert executor.return_code == 0
    assert not executor.is_running


@pytest.mark.asyncio
async def test_executor_nonzero_exit():
    executor = hf.RunExecutor._from_noop_cmd("--exit-code", "7")
    return_code = await executor.run()

    assert return_code == 7
    assert executor.return_code == 7
    assert not executor.is_running


@pytest.mark.asyncio
async def test_executor_abort():
    executor = hf.RunExecutor._from_noop_cmd("--sleep", "60")
    task = asyncio.create_task(executor.run())

    while executor.pid is None:
        await asyncio.sleep(0)

    executor.abort()

    return_code = await asyncio.wait_for(task, timeout=5)

    assert return_code == ABORT_EXIT_CODE
    assert not executor.is_running


def test_ping_request_to_dict():
    request = PingRequest()
    assert request.to_dict() == {"command": "ping"}


def test_ping_request_from_dict():
    request = JobscriptRequest.from_dict({"command": "ping"})
    assert request == PingRequest()


def test_ok_response_to_dict():
    response = OkResponse()
    assert response.to_dict() == {"ok": True}


class FakeExecution:
    def __init__(self):
        self._app = hf
        self.active_executors = {}


@pytest_asyncio.fixture
async def jobscript_server():
    execution = FakeExecution()
    server = hf.JobscriptServer(execution)

    port = await server.start()
    task = asyncio.create_task(server.run())

    try:
        yield server, execution, port
    finally:
        task.cancel()
        await asyncio.gather(
            task,
            return_exceptions=True,
        )


async def send_request(port, request):
    """Helper to deliberately talk over ZMQ rather than calling server methods, so we can
    test the protocol boundary.
    """
    context = zmq.asyncio.Context.instance()
    socket = context.socket(zmq.REQ)
    socket.setsockopt(zmq.LINGER, 0)

    try:
        socket.connect(f"tcp://127.0.0.1:{port}")
        await socket.send_json(request.to_dict())
        return await asyncio.wait_for(socket.recv_json(), timeout=2)
    finally:
        socket.close()


@pytest.mark.asyncio
async def test_ping(jobscript_server):
    _, _, port = jobscript_server
    response = await send_request(port, PingRequest())
    assert response == {"ok": True}


@pytest.mark.asyncio
async def test_status_no_active_runs(jobscript_server):
    _, _, port = jobscript_server
    response = await send_request(port, StatusRequest())
    assert response == {"ok": True, "runs": []}


@pytest.mark.asyncio
async def test_abort_unknown_run(jobscript_server):
    _, _, port = jobscript_server
    response = await send_request(port, AbortRequest(run_id=6))
    assert response["ok"] is False
    assert "6" in response["error"]


@pytest.mark.asyncio
async def test_unknown_command(jobscript_server):
    _, _, port = jobscript_server
    context = zmq.asyncio.Context.instance()
    socket = context.socket(zmq.REQ)
    socket.setsockopt(zmq.LINGER, 0)
    try:
        socket.connect(f"tcp://127.0.0.1:{port}")
        await socket.send_json({"command": "banana"})
        response = await asyncio.wait_for(socket.recv_json(), timeout=2)
    finally:
        socket.close()

    assert response["ok"] is False
    assert "banana" in response["error"]


@pytest.mark.asyncio
async def test_server_survives_invalid_request(jobscript_server):
    _, _, port = jobscript_server
    context = zmq.asyncio.Context.instance()
    socket = context.socket(zmq.REQ)
    socket.setsockopt(zmq.LINGER, 0)
    try:
        socket.connect(f"tcp://127.0.0.1:{port}")
        await socket.send_json({"command": "banana"})
        response = await asyncio.wait_for(socket.recv_json(), timeout=2)
        assert response["ok"] is False

        # same server should still handle another request:
        await socket.send_json(PingRequest().to_dict())
        response = await asyncio.wait_for(socket.recv_json(), timeout=2)
        assert response == {"ok": True}

    finally:
        socket.close()


@pytest.mark.asyncio
async def test_status_running_executor(jobscript_server):
    _, execution, port = jobscript_server
    run_id = 8
    executor = hf.RunExecutor._from_noop_cmd("--sleep", "60")
    execution.active_executors[run_id] = executor
    executor_task = asyncio.create_task(executor.run())
    try:
        # wait until the subprocess has actually started.
        while executor.pid is None:
            await asyncio.sleep(0)

        response = await send_request(port, StatusRequest())

        assert response == {
            "ok": True,
            "runs": [
                {
                    "run_id": run_id,
                    "pid": executor.pid,
                    "running": True,
                }
            ],
        }

    finally:
        executor.abort()
        await asyncio.wait_for(executor_task, timeout=5)
        execution.active_executors.pop(run_id, None)


@pytest.mark.asyncio
async def test_abort_running_executor(jobscript_server):
    _, execution, port = jobscript_server
    run_id = 2348
    executor = hf.RunExecutor._from_noop_cmd("--sleep", "60")
    execution.active_executors[run_id] = executor
    executor_task = asyncio.create_task(executor.run())

    try:
        # ensure the subprocess is running before requesting the abort.
        while executor.pid is None:
            await asyncio.sleep(0)

        response = await send_request(port, AbortRequest(run_id=run_id))
        assert response == {"ok": True}

        return_code = await asyncio.wait_for(executor_task, timeout=5)

        assert return_code == ABORT_EXIT_CODE
        assert executor.return_code == ABORT_EXIT_CODE
        assert not executor.is_running

    finally:
        if not executor_task.done():
            executor.abort()
            await asyncio.wait_for(executor_task, timeout=5)
        execution.active_executors.pop(run_id, None)


@pytest.mark.asyncio
async def test_timeit_running_executor(jobscript_server):
    _, execution, port = jobscript_server
    run_id = 9834
    executor = hf.RunExecutor._from_noop_cmd("--sleep", "60")
    execution.active_executors[run_id] = executor
    executor_task = asyncio.create_task(executor.run())

    try:
        while executor.pid is None:
            await asyncio.sleep(0)

        response = await send_request(
            port,
            TimeItRequest(run_id=run_id, orchestration_time=1.25, work_time=0.75),
        )

        assert response == {"ok": True}
        assert executor.child_orchestration_times == [1.25]
        assert executor.child_work_times == [0.75]

    finally:
        if not executor_task.done():
            executor.abort()
            await asyncio.wait_for(executor_task, timeout=5)
        execution.active_executors.pop(run_id, None)


@pytest.mark.asyncio
async def test_timeit_orchestration_time_only(jobscript_server):
    _, execution, port = jobscript_server
    run_id = 445
    executor = hf.RunExecutor._from_noop_cmd("--sleep", "60")
    execution.active_executors[run_id] = executor
    executor_task = asyncio.create_task(executor.run())

    try:
        while executor.pid is None:
            await asyncio.sleep(0)

        response = await send_request(
            port,
            TimeItRequest(run_id=run_id, orchestration_time=1.25),
        )

        assert response == {"ok": True}
        assert executor.child_orchestration_times == [1.25]
        assert executor.child_work_times == []

    finally:
        if not executor_task.done():
            executor.abort()
            await asyncio.wait_for(executor_task, timeout=5)
        execution.active_executors.pop(run_id, None)


@pytest.mark.asyncio
async def test_timeit_work_time_only(jobscript_server):
    _, execution, port = jobscript_server
    run_id = 755
    executor = hf.RunExecutor._from_noop_cmd("--sleep", "60")
    execution.active_executors[run_id] = executor
    executor_task = asyncio.create_task(executor.run())

    try:
        while executor.pid is None:
            await asyncio.sleep(0)

        response = await send_request(
            port,
            TimeItRequest(run_id=run_id, work_time=0.75),
        )

        assert response == {"ok": True}
        assert executor.child_orchestration_times == []
        assert executor.child_work_times == [0.75]

    finally:
        if not executor_task.done():
            executor.abort()
            await asyncio.wait_for(executor_task, timeout=5)
        execution.active_executors.pop(run_id, None)


@pytest.mark.asyncio
async def test_timeit_unknown_run(jobscript_server):
    _, _, port = jobscript_server
    response = await send_request(
        port,
        TimeItRequest(run_id=444, orchestration_time=1.25, work_time=0.75),
    )
    assert response["ok"] is False
    assert "444" in response["error"]


def test_abort_request_rejects_invalid_run_id():
    with pytest.raises(InvalidRequestError):
        AbortRequest(run_id="42")


def test_abort_request_rejects_bool_run_id():
    with pytest.raises(InvalidRequestError):
        AbortRequest(run_id=True)


@pytest.mark.parametrize(
    "field, value",
    [
        ("orchestration_time", "1.25"),
        ("work_time", "0.75"),
        ("orchestration_time", True),
        ("work_time", False),
    ],
)
def test_timeit_request_rejects_invalid_times(field, value):
    kwargs = {"run_id": 42, field: value}
    with pytest.raises(InvalidRequestError):
        TimeItRequest(**kwargs)


def test_request_from_dict_rejects_missing_command():
    with pytest.raises(InvalidRequestError):
        JobscriptRequest.from_dict({})


def test_request_from_dict_rejects_unknown_command():
    with pytest.raises(InvalidRequestError):
        JobscriptRequest.from_dict({"command": "banana"})


def test_request_from_dict_rejects_missing_run_id():
    with pytest.raises(InvalidRequestError):
        JobscriptRequest.from_dict({"command": "abort"})


def test_request_from_dict_rejects_unexpected_fields():
    with pytest.raises(InvalidRequestError):
        JobscriptRequest.from_dict(
            {
                "command": "abort",
                "run_id": 42,
                "banana": "hello",
            }
        )


@pytest.mark.parametrize(
    "data, expected_type",
    [
        ({"command": "ping"}, PingRequest),
        ({"command": "status"}, StatusRequest),
        (
            {"command": "abort", "run_id": 42},
            AbortRequest,
        ),
        (
            {
                "command": "timeit",
                "run_id": 42,
                "work_time": 1.5,
            },
            TimeItRequest,
        ),
    ],
)
def test_request_from_dict_dispatches_to_request_type(data, expected_type):
    request = JobscriptRequest.from_dict(data)
    assert isinstance(request, expected_type)


def test_error_response_to_dict():
    response = ErrorResponse(error="Something went wrong.")
    assert response.to_dict() == {"ok": False, "error": "Something went wrong."}


def test_status_response_to_dict():
    response = StatusResponse(runs=[RunStatus(run_id=42, pid=1234, running=True)])
    assert response.to_dict() == {
        "ok": True,
        "runs": [{"run_id": 42, "pid": 1234, "running": True}],
    }


def test_status_response_allows_missing_pid():
    response = StatusResponse(runs=[RunStatus(run_id=42, pid=None, running=False)])
    assert response.to_dict() == {
        "ok": True,
        "runs": [{"run_id": 42, "pid": None, "running": False}],
    }


@pytest.mark.asyncio
async def test_server_stops_cleanly():
    execution = FakeExecution()
    server = hf.JobscriptServer(execution)

    await server.start()
    server_task = asyncio.create_task(server.run())

    # Give server.run() a chance to start and reach recv_json().
    await asyncio.sleep(0)

    assert server.socket is not None
    assert not server_task.done()

    server_task.cancel()

    await asyncio.gather(server_task, return_exceptions=True)

    assert server_task.cancelled()
    assert server.socket is None


@pytest.mark.asyncio
async def test_server_run_requires_start():
    execution = FakeExecution()
    server = hf.JobscriptServer(execution)
    with pytest.raises(RuntimeError, match=r"start\(\) must be called first"):
        await server.run()
