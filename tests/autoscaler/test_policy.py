import pytest

from calango.autoscaler.policy import Action, decide


def decision(*, queued=0, running=0, workers=1, now=100, below_since=None):
    return decide(
        queued=queued,
        running=running,
        workers=workers,
        concurrency=2,
        minimum=1,
        maximum=5,
        now=now,
        below_since=below_since,
        cooldown=60,
    )


@pytest.mark.parametrize(
    ("queued", "running", "workers", "action", "count", "desired"),
    [
        (0, 0, 0, Action.SCALE_UP, 1, 1),
        (0, 0, 1, Action.HOLD, 0, 1),
        (12, 3, 1, Action.SCALE_UP, 4, 5),
        (100, 5, 4, Action.SCALE_UP, 1, 5),
        (1, 2, 1, Action.SCALE_UP, 1, 2),
    ],
)
def test_targets_and_immediate_scale_up(queued, running, workers, action, count, desired):
    result = decision(queued=queued, running=running, workers=workers)
    assert (result.action, result.count, result.desired) == (action, count, desired)


def test_scale_down_requires_cooldown_and_removes_one():
    assert decision(workers=5, below_since=41).action == Action.HOLD
    result = decision(workers=5, below_since=40)
    assert (result.action, result.count, result.desired) == (Action.SCALE_DOWN, 1, 1)


def test_returning_demand_cancels_pending_downscale():
    assert decision(workers=2, below_since=40, queued=4).action == Action.HOLD
    assert decision(workers=2, below_since=40, queued=5).action == Action.SCALE_UP
    assert decision(workers=2, below_since=None, now=101).action == Action.HOLD
