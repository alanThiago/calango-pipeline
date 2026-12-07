from unittest.mock import MagicMock

import pytest

from calango.autoscaler.drain import DrainOutcome, Worker, drain_one

BUSY = Worker("a" * 64, "busy")
TARGET = Worker("b" * 64, "target")


@pytest.fixture
def harness():
    control = MagicMock()
    cluster = MagicMock()
    cluster.active.return_value = {BUSY.node: [{"id": "busy-task"}], TARGET.node: []}
    cluster.reserved.return_value = {BUSY.node: [], TARGET.node: []}
    target = MagicMock()
    for command in ("active", "scheduled", "reserved", "active_queues"):
        getattr(target, command).return_value = {TARGET.node: []}
    control.inspect.side_effect = lambda destination, timeout: target if destination else cluster
    control.cancel_consumer.return_value = [{TARGET.node: {"ok": "cancelled"}}]
    control.add_consumer.return_value = [{TARGET.node: {"ok": "restored"}}]
    return control, target


def exercise(control, timeout=2, *, stop_during_wait=False):
    now = 0
    stop = MagicMock()
    stop.is_set.return_value = False

    def wait(seconds):
        nonlocal now
        now += seconds
        if stop_during_wait:
            stop.is_set.return_value = True

    stop.wait.side_effect = wait
    remove = MagicMock()
    result = drain_one(
        control, [BUSY, TARGET], remove, timeout=timeout, stop=stop, clock=lambda: now
    )
    return result, remove


def test_drained_node_removes_exact_container(harness):
    control, _ = harness
    result, remove = exercise(control)
    assert result == DrainOutcome.REMOVED
    remove.assert_called_once_with(TARGET)
    control.cancel_consumer.assert_called_once_with(
        "default", destination=[TARGET.node], reply=True, timeout=2
    )
    control.add_consumer.assert_not_called()


@pytest.mark.parametrize(
    ("command", "response"),
    [
        ("active", {TARGET.node: [{"id": "running"}]}),
        ("reserved", {TARGET.node: [{"id": "waiting"}]}),
        ("active_queues", {TARGET.node: [{"name": "default"}]}),
        ("active", None),
        ("reserved", {BUSY.node: []}),
    ],
)
def test_timeout_restores_consumer_without_removal(harness, command, response):
    control, target = harness
    getattr(target, command).return_value = response
    result, remove = exercise(control)
    assert result == DrainOutcome.DEFERRED
    remove.assert_not_called()
    control.add_consumer.assert_called_once_with(
        "default", destination=[TARGET.node], reply=True, timeout=2
    )


def test_worker_can_finish_active_work_before_removal(harness):
    control, target = harness
    target.active.side_effect = [{TARGET.node: [{"id": "finishing"}]}, {TARGET.node: []}]
    result, remove = exercise(control)
    assert result == DrainOutcome.REMOVED
    assert target.active.call_count == 2
    remove.assert_called_once_with(TARGET)


def test_interrupted_drain_restores_consumer(harness):
    control, target = harness
    target.reserved.return_value = {TARGET.node: [{"id": "waiting"}]}
    result, remove = exercise(control, stop_during_wait=True)
    assert result == DrainOutcome.DEFERRED
    remove.assert_not_called()
    control.add_consumer.assert_called_once()


def test_unconfirmed_cancellation_never_removes(harness):
    control, _ = harness
    control.cancel_consumer.return_value = []
    result, remove = exercise(control)
    assert result == DrainOutcome.DEFERRED
    remove.assert_not_called()
    control.add_consumer.assert_called_once()


@pytest.mark.parametrize("reply", [{TARGET.node: [{"id": "reserved"}]}, {}])
def test_no_idle_worker_does_not_cancel_consumer(harness, reply):
    control, _ = harness
    control.inspect(destination=None, timeout=2).reserved.return_value = reply
    result, remove = exercise(control)
    assert result == DrainOutcome.NO_IDLE_WORKER
    control.cancel_consumer.assert_not_called()
    control.add_consumer.assert_not_called()
    remove.assert_not_called()
