from unittest.mock import MagicMock, call

from calango.autoscaler import docker_backend
from calango.autoscaler.docker_backend import DockerBackend
from calango.autoscaler.drain import Worker


def test_remove_drained_uses_configured_timeout(monkeypatch):
    worker = Worker("a" * 64, "worker")
    docker = MagicMock()
    monkeypatch.setattr(docker_backend, "_docker", docker)
    backend = DockerBackend(stop_timeout_seconds=42)
    monkeypatch.setattr(backend, "workers", lambda: [worker])

    backend.remove_drained(worker)

    assert docker.call_args_list == [
        call("stop", "--timeout", "42", worker.container_id, timeout=52),
        call("rm", worker.container_id),
    ]
