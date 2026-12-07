import csv
import json
import logging
import signal
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from time import monotonic

from psycopg import connect

from calango.autoscaler.docker_backend import DockerBackend
from calango.autoscaler.drain import DrainOutcome, drain_one
from calango.autoscaler.metrics import measure_demand
from calango.autoscaler.policy import Action, decide, desired_workers
from calango.config import AirflowMetadataSettings, AutoscalerSettings

logger = logging.getLogger(__name__)
TIMELINE = Path("/var/lib/calango-autoscaler/autoscaler_timeline.csv")
COLUMNS = (
    "timestamp",
    "queued",
    "running",
    "workers_atuais",
    "workers_desejados",
    "decisão",
    "motivo",
)


def run_loop(settings, conninfo, control, backend, stop: Event, timeline: Path) -> None:
    below_since = None
    timeline.parent.mkdir(parents=True, exist_ok=True)
    with timeline.open("a", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=COLUMNS)
        if stream.tell() == 0:
            writer.writeheader()
        while not stop.is_set():
            row = dict.fromkeys(COLUMNS)
            row["timestamp"] = datetime.now(UTC).isoformat()
            try:
                workers = backend.workers()
                row["workers_atuais"] = len(workers)
                with connect(
                    conninfo, connect_timeout=3, options="-c statement_timeout=5000"
                ) as conn:
                    queued, running = measure_demand(conn)
                now = monotonic()
                desired = desired_workers(
                    queued,
                    running,
                    settings.worker_concurrency,
                    settings.min_workers,
                    settings.max_workers,
                )
                if desired >= len(workers):
                    below_since = None
                elif below_since is None:
                    below_since = now
                decision = decide(
                    queued=queued,
                    running=running,
                    workers=len(workers),
                    concurrency=settings.worker_concurrency,
                    minimum=settings.min_workers,
                    maximum=settings.max_workers,
                    now=now,
                    below_since=below_since,
                    cooldown=settings.scale_down_cooldown_seconds,
                )
                row.update(
                    queued=queued,
                    running=running,
                    workers_desejados=decision.desired,
                    decisão=decision.action,
                    motivo=decision.reason,
                )
                if not stop.is_set() and decision.action == Action.SCALE_UP:
                    backend.scale_up(decision.desired)
                elif decision.action == Action.SCALE_DOWN:
                    outcome = drain_one(
                        control,
                        workers,
                        backend.remove_drained,
                        timeout=settings.drain_timeout_seconds,
                        stop=stop,
                    )
                    if outcome != DrainOutcome.REMOVED:
                        row.update(decisão=Action.HOLD, motivo=outcome.value)
            except Exception as exc:
                below_since = None
                row["decisão"] = row["decisão"] or Action.HOLD
                row["motivo"] = f"cycle failed: {type(exc).__name__}: {exc}"
            logger.info("%s", json.dumps(row, ensure_ascii=False))
            writer.writerow(row)
            stream.flush()
            stop.wait(settings.poll_interval_seconds)


def main() -> None:
    from airflow.providers.celery.executors.celery_executor import app

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = AutoscalerSettings()
    metadata = AirflowMetadataSettings()
    stop = Event()

    def request_stop(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    backend = DockerBackend(settings.stop_timeout_seconds)
    run_loop(settings, metadata.conninfo, app.control, backend, stop, TIMELINE)
