"""Profiling preserves nested calls while monitoring workers overlap."""

from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from threading import Barrier

import pytest

from hpcflow.sdk.log import TimeIt


@pytest.fixture
def profiling():
    session = TimeIt()
    with session.activate():
        yield session


def test_overlapping_workers_have_independent_nested_timings(profiling):
    barrier = Barrier(4)

    @TimeIt.decorator
    def leaf():
        return 42

    @TimeIt.decorator
    def worker(index):
        with TimeIt(f"worker-{index}"):
            barrier.wait(timeout=10)
            return leaf()

    with TimeIt("main"):
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [
                executor.submit(copy_context().run, worker, index) for index in range(4)
            ]
            assert [future.result() for future in futures] == [42] * 4
        assert profiling.trace == ["main"]

    assert profiling.trace == []
    assert profiling.trace_idx == []
    assert len(profiling.timers[(worker.__qualname__,)]) == 4
    assert len(profiling.timers[("main",)]) == 1
    for index in range(4):
        key = (worker.__qualname__, f"worker-{index}")
        assert len(profiling.timers[key]) == 1
        assert len(profiling.timers[(*key, leaf.__qualname__)]) == 1
    assert len(profiling.timers) == 10


def test_exception_restores_context_and_decorated_nesting(profiling):
    @TimeIt.decorator
    def failing():
        with TimeIt("disk read"):
            raise OSError("unreadable")

    @TimeIt.decorator
    def successful():
        return 1

    with TimeIt("parent"):
        with pytest.raises(OSError, match="unreadable"):
            failing()
        assert profiling.trace == ["parent"]
        assert successful() == 1
    assert set(profiling.timers) == {
        ("parent",),
        ("parent", failing.__qualname__),
        ("parent", failing.__qualname__, "disk read"),
        ("parent", successful.__qualname__),
    }
    assert profiling.trace == []
    assert profiling.trace_idx == []


def test_disabled_profiling_does_not_collect_timings():
    session = TimeIt()

    @TimeIt.decorator
    def read():
        with TimeIt("disk read"):
            return 1

    assert read() == 1
    assert not session.timers
    assert not session.trace
