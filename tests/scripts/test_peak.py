from datetime import datetime
from pathlib import Path
from runpy import run_path

import httpx
import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


@pytest.fixture(scope="module")
def simulation():
    return run_path(str(SCRIPTS / "simulate_peak.py"))


@pytest.fixture(scope="module")
def plotting():
    return run_path(str(SCRIPTS / "plot_timeline.py"))


def test_peak_payload_and_task_counts(simulation):
    assert simulation["run_payload"]("peak-01", 20) == {
        "dag_run_id": "peak-01",
        "logical_date": None,
        "conf": {"simulated_delay_seconds": 20},
    }
    tasks = [
        {"state": "failed", "try_number": 1},
        {"state": "success", "try_number": 2},
        {"state": "up_for_retry", "try_number": 1},
        {"state": "success", "try_number": 1},
    ]
    assert simulation["task_counts"](tasks) == (1, 2)


@pytest.mark.parametrize(("state", "exit_code"), [("success", 0), ("failed", 1)])
def test_simulation_reports_terminal_states(simulation, state, exit_code, capsys):
    def respond(request):
        if request.method == "POST":
            return httpx.Response(201, json={"state": "queued"})
        if request.url.path.endswith("/taskInstances"):
            return httpx.Response(200, json={"task_instances": [{"state": state, "try_number": 1}]})
        return httpx.Response(200, json={"state": state})

    with httpx.Client(
        base_url="http://example.test", transport=httpx.MockTransport(respond)
    ) as client:
        assert simulation["simulate"](client, 2, 20, 5) == exit_code
    output = capsys.readouterr().out
    assert output.count(f": {state} |") == 2
    assert f"{2 if exit_code else 0} tasks com falha" in output
    assert "Duração total:" in output


def test_read_and_plot_synthetic_timeline(plotting, tmp_path, monkeypatch):
    monkeypatch.setenv("MPLCONFIGDIR", str(tmp_path))
    source = tmp_path / "timeline.csv"
    source.write_text(
        "timestamp,queued,running,workers_atuais,workers_desejados,decisão,motivo\n"
        "2026-12-06T23:00:00Z,0,0,1,1,HOLD,idle\n"
        "2026-12-06T23:02:00Z,0,0,5,1,SCALE_DOWN,low\n"
        "2026-12-06T23:01:00Z,11,4,2,5,SCALE_UP,peak\n"
        "2026-12-06T23:03:00Z,,,2,,HOLD,error\n",
        encoding="utf-8",
    )
    samples = plotting["read_timeline"](source, datetime.fromisoformat("2026-12-06T23:00:30Z"))
    assert [(sample.current, sample.desired, sample.tasks) for sample in samples] == [
        (2, 5, 15),
        (5, 1, 0),
    ]
    destination = tmp_path / "report" / "timeline.png"
    plotting["plot_timeline"](samples, destination)
    assert destination.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")


def test_timeline_rejects_missing_columns(plotting, tmp_path):
    source = tmp_path / "broken.csv"
    source.write_text("timestamp,queued\n", encoding="utf-8")
    with pytest.raises(ValueError, match="CSV sem as colunas"):
        plotting["read_timeline"](source)
