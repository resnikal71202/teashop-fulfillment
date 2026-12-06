"""Bounded queue per worker thread, like OrderPipeline in teashop-orders. No Pulsar."""

from __future__ import annotations

import logging
import threading
import zlib
from collections.abc import Callable
from queue import Queue

log = logging.getLogger(__name__)


class WorkerPool[T]:
    """Items with the same key go to the same worker, so they stay in order.

    `make_process` runs once per worker: state created there belongs to one
    thread and needs no lock.
    """

    def __init__(
        self,
        make_process: Callable[[], Callable[[T], None]],
        *,
        workers: int = 4,
        capacity: int = 64,
    ) -> None:
        if workers < 1 or capacity < 1:  # Queue(0) would be unbounded
            raise ValueError("workers and capacity must be at least 1")
        self._queues: list[Queue[T | None]] = [Queue(capacity) for _ in range(workers)]
        self._threads = [
            threading.Thread(
                target=self._work, args=(queue, make_process()), name=f"worker-{i}"
            )
            for i, queue in enumerate(self._queues)
        ]
        for thread in self._threads:
            thread.start()

    def submit(self, key: str, item: T) -> None:
        """Blocks while the worker's queue is full (backpressure)."""
        self._queues[zlib.crc32(key.encode()) % len(self._queues)].put(item)

    def close(self) -> None:
        """Finishes everything already queued, then stops the workers. Call it
        from the submitting thread, after the last submit."""
        for queue in self._queues:
            queue.put(None)
        for thread in self._threads:
            thread.join()

    @staticmethod
    def _work(queue: Queue[T | None], process: Callable[[T], None]) -> None:
        while (item := queue.get()) is not None:
            try:
                process(item)
            except Exception:
                # A dead worker would fill its queue and block submit forever.
                log.exception("worker failed on an item")
