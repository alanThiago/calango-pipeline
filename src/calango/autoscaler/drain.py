import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from threading import Event
from time import monotonic

logger = logging.getLogger(__name__)
QUEUE = "default"


@dataclass(frozen=True)
class Worker:
    container_id: str
    hostname: str

    @property
    def node(self) -> str:
        return f"celery@{self.hostname}"


def inspect(control, command: str, node: str | None = None) -> dict:
    target = [node] if node else None
    return getattr(control.inspect(destination=target, timeout=2), command)() or {}


def _queue_command(control, command: str, node: str) -> bool:
    replies = getattr(control, command)(QUEUE, destination=[node], reply=True, timeout=2)
    return any("ok" in reply.get(node, {}) for reply in (replies or []))


def _drainable(control, node: str) -> bool:
    # cancel_consumer schedules cancellation asynchronously. Confirm it took effect.
    # Query reserved before active so a reserved -> active transition cannot hide a task.
    return all(
        inspect(control, command, node).get(node) == []
        for command in ("active_queues", "scheduled", "reserved", "active")
    )


def drain_one(
    control,
    workers: Sequence[Worker],
    remove: Callable[[Worker], None],
    *,
    timeout: float,
    stop: Event,
    clock: Callable[[], float] = monotonic,
) -> bool:
    """Remove only a targeted node that positively confirms it is drained."""
    active = inspect(control, "active")
    candidates = [worker for worker in workers if isinstance(active.get(worker.node), list)]
    if not candidates or stop.is_set():
        return False
    worker = min(candidates, key=lambda item: (len(active[item.node]), item.node))
    deadline = clock() + timeout
    removed = False
    try:
        if not _queue_command(control, "cancel_consumer", worker.node):
            logger.warning("cancel_consumer not confirmed: %s", worker.node)
            return False
        while not stop.is_set() and clock() < deadline:
            if _drainable(control, worker.node) and not stop.is_set() and clock() < deadline:
                remove(worker)
                removed = True
                logger.info(
                    "removed drained worker %s container=%s", worker.node, worker.container_id
                )
                return True
            stop.wait(max(0, min(1, deadline - clock())))
        logger.warning("drain timed out or interrupted: %s", worker.node)
        return False
    finally:
        if not removed:
            try:
                if not _queue_command(control, "add_consumer", worker.node):
                    logger.error("add_consumer not confirmed: %s", worker.node)
            except Exception:
                logger.exception("could not restore consumer: %s", worker.node)
