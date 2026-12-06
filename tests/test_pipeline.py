from __future__ import annotations

import threading
from collections.abc import Callable

import pytest

from teashop_fulfillment.pipeline import WorkerPool


def test_same_key_stays_in_order_on_one_thread() -> None:
    seen: dict[str, list[tuple[int, str]]] = {f"ord-{i}": [] for i in range(20)}

    def process(item: tuple[str, int]) -> None:
        key, n = item
        seen[key].append((n, threading.current_thread().name))

    pool = WorkerPool[tuple[str, int]](lambda: process, workers=4, capacity=2)
    for n in range(50):
        for key in seen:
            pool.submit(key, (key, n))
    pool.close()  # drains the queues

    for entries in seen.values():
        assert [n for n, _ in entries] == list(range(50))
        assert len({thread for _, thread in entries}) == 1
    assert len({entries[0][1] for entries in seen.values()}) == 4


def test_workers_run_in_parallel() -> None:
    both = threading.Barrier(2)
    met: list[int] = []

    def process(_: str) -> None:
        both.wait(5)  # raises unless two workers are in here at once
        met.append(1)

    pool = WorkerPool[str](lambda: process, workers=2)
    pool.submit("a", "a")  # crc32: "a" is odd, "d" is even
    pool.submit("d", "d")
    pool.close()
    assert len(met) == 2


def test_full_queue_blocks_submit() -> None:
    started, release, submitted = (threading.Event() for _ in range(3))

    def process(_: int) -> None:
        started.set()
        release.wait(5)

    pool = WorkerPool[int](lambda: process, workers=1, capacity=1)
    pool.submit("k", 1)
    assert started.wait(5)  # 1 is in progress, the queue is empty
    pool.submit("k", 2)  # fills the queue

    def third() -> None:
        pool.submit("k", 3)
        submitted.set()

    submitter = threading.Thread(target=third)
    submitter.start()
    assert not submitted.wait(0.2)
    release.set()
    assert submitted.wait(5)
    submitter.join()
    pool.close()


def test_worker_survives_a_failure_and_owns_its_state() -> None:
    states: list[list[int]] = []

    def make_process() -> Callable[[int], None]:
        state: list[int] = []
        states.append(state)

        def process(n: int) -> None:
            if n == 1:
                raise RuntimeError("boom")
            state.append(n)

        return process

    pool = WorkerPool[int](make_process, workers=2)
    for n in range(3):
        pool.submit("k", n)
    pool.close()
    assert sorted(states) == [[], [0, 2]]


@pytest.mark.parametrize(("workers", "capacity"), [(0, 1), (1, 0)])
def test_rejects_invalid_sizes(workers: int, capacity: int) -> None:
    with pytest.raises(ValueError):
        WorkerPool[int](lambda: lambda _: None, workers=workers, capacity=capacity)
