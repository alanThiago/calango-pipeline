"""Trigger and observe a concurrent batch through the local Airflow REST API."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from time import monotonic, sleep
from uuid import uuid4

import httpx

from calango.config import AirflowLocalSettings

DAG = "/api/v2/dags/marketplace_ingestion"
RUNS = f"{DAG}/dagRuns"
TERMINAL = {"success", "failed"}


def run_payload(run_id: str, delay: int) -> dict:
    return {
        "dag_run_id": run_id,
        "logical_date": None,
        "conf": {"simulated_delay_seconds": delay},
    }


def task_counts(tasks: list[dict]) -> tuple[int, int]:
    failed = sum(task["state"] == "failed" for task in tasks)
    retried = sum(
        task["state"] == "up_for_retry" or (task.get("try_number") or 0) > 1 for task in tasks
    )
    return failed, retried


def _request(client: httpx.Client, method: str, path: str, **kwargs) -> dict:
    response = client.request(method, path, **kwargs)
    response.raise_for_status()
    return response.json()


def simulate(client: httpx.Client, runs: int, delay: int, timeout: int) -> int:
    batch = f"black-friday-{uuid4().hex[:12]}"
    run_ids = [f"{batch}-{index:02}" for index in range(1, runs + 1)]
    start = monotonic()
    print(
        f"Início UTC: {datetime.now(UTC).isoformat()} | "
        f"Disparando {runs} runs concorrentes ({delay}s por captura).",
        flush=True,
    )
    states = {}
    with ThreadPoolExecutor(max_workers=min(runs, 32)) as pool:
        requests = [
            pool.submit(_request, client, "POST", RUNS, json=run_payload(run_id, delay))
            for run_id in run_ids
        ]
        for run_id, request in zip(run_ids, requests, strict=True):
            try:
                states[run_id] = request.result()["state"]
                print(f"Disparada: {run_id}", flush=True)
            except httpx.HTTPError as exc:
                states[run_id] = "trigger_error"
                print(f"Erro ao disparar {run_id}: {exc}", flush=True)

    pending = {run_id for run_id in run_ids if states[run_id] != "trigger_error"}
    while pending and monotonic() - start < timeout:
        for run_id in sorted(pending):
            states[run_id] = _request(client, "GET", f"{RUNS}/{run_id}")["state"]
        pending = {run_id for run_id in pending if states[run_id] not in TERMINAL}
        if pending:
            sleep(min(3, max(0, timeout - (monotonic() - start))))

    failures = retries = 0
    incomplete = False
    for run_id in run_ids:
        state = states[run_id]
        if state not in TERMINAL:
            incomplete = True
            print(f"{run_id}: {state} (sem estado terminal)")
            continue
        tasks = _request(client, "GET", f"{RUNS}/{run_id}/taskInstances")["task_instances"]
        failed, retried = task_counts(tasks)
        failures += failed
        retries += retried
        print(f"{run_id}: {state} | tasks com falha: {failed} | tasks com retry: {retried}")
    qualifier = " (runs concluídas)" if incomplete else ""
    print(f"Total{qualifier}: {failures} tasks com falha, {retries} com retry.")
    print(f"Duração total: {monotonic() - start:.1f}s")
    return int(any(state != "success" for state in states.values()))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--delay-seconds", type=int, default=20)
    parser.add_argument("--timeout-seconds", type=int, default=900)
    args = parser.parse_args()
    if args.runs < 1 or args.delay_seconds < 0 or args.timeout_seconds < 1:
        parser.error("--runs e --timeout-seconds devem ser positivos, --delay-seconds não negativo")

    settings = AirflowLocalSettings()
    try:
        with httpx.Client(base_url=f"http://127.0.0.1:{settings.api_port}", timeout=10) as client:
            auth = _request(
                client,
                "POST",
                "/auth/token",
                json={
                    "username": settings.admin_user,
                    "password": settings.admin_password.get_secret_value(),
                },
            )
            client.headers["Authorization"] = f"Bearer {auth['access_token']}"
            if _request(client, "GET", DAG)["is_paused"]:
                parser.exit(1, "A DAG está pausada. Ative-a no Airflow antes da simulação.\n")
            return simulate(client, args.runs, args.delay_seconds, args.timeout_seconds)
    except httpx.HTTPError as exc:
        parser.exit(1, f"Falha ao consultar o Airflow: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
