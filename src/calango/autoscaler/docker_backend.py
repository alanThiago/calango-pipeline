import subprocess

from calango.autoscaler.drain import Worker

PROJECT = "calango-workers"
SERVICE = "airflow-worker"
FILTERS = (
    "--filter",
    f"label=com.docker.compose.project={PROJECT}",
    "--filter",
    f"label=com.docker.compose.service={SERVICE}",
    "--filter",
    "label=com.docker.compose.oneoff=False",
)


def _docker(*args: str, timeout: float | None = 60) -> str:
    return subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True, timeout=timeout
    ).stdout


class DockerBackend:
    def workers(self) -> list[Worker]:
        ids = _docker("ps", "--quiet", *FILTERS).splitlines()
        if not ids:
            return []
        rows = _docker("inspect", "--format", "{{.Id}} {{.Config.Hostname}}", *ids)
        return [Worker(*line.split()) for line in rows.splitlines()]

    def scale_up(self, target: int) -> None:
        # Count stopped replicas too. Compose must never receive a reducing target.
        existing = _docker("ps", "--all", "--quiet", *FILTERS).splitlines()
        if len(existing) > target:
            raise RuntimeError("scale-up refused: replicas already exceed the target")
        _docker(
            "compose",
            "--env-file",
            ".env",
            "-f",
            "compose/workers-dynamic.yaml",
            "up",
            "-d",
            "--no-recreate",
            "--scale",
            f"{SERVICE}={target}",
        )

    def remove_drained(self, worker: Worker) -> None:
        if worker not in self.workers():
            raise RuntimeError(f"drained worker is no longer present: {worker.node}")
        # Wait for warm shutdown indefinitely. Docker must not force SIGKILL.
        _docker("stop", "--timeout", "-1", worker.container_id, timeout=None)
        _docker("rm", worker.container_id)
