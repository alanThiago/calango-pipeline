from dataclasses import dataclass
from enum import StrEnum


class Action(StrEnum):
    SCALE_UP = "SCALE_UP"
    SCALE_DOWN = "SCALE_DOWN"
    HOLD = "HOLD"


@dataclass(frozen=True)
class Decision:
    action: Action
    count: int
    desired: int
    reason: str


def desired_workers(queued: int, running: int, concurrency: int, minimum: int, maximum: int) -> int:
    return max(minimum, min(maximum, (queued + running + concurrency - 1) // concurrency))


def decide(
    *,
    queued: int,
    running: int,
    workers: int,
    concurrency: int,
    minimum: int,
    maximum: int,
    now: float,
    below_since: float | None,
    cooldown: float,
) -> Decision:
    desired = desired_workers(queued, running, concurrency, minimum, maximum)
    if desired > workers:
        return Decision(Action.SCALE_UP, desired - workers, desired, "demand exceeds capacity")
    if desired == workers:
        return Decision(Action.HOLD, 0, desired, "capacity matches demand")
    if below_since is None or now - below_since < cooldown:
        return Decision(Action.HOLD, 0, desired, "scale-down cooldown")
    return Decision(Action.SCALE_DOWN, 1, desired, "lower demand sustained through cooldown")
