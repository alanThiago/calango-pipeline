from unittest.mock import MagicMock

from calango.autoscaler.metrics import measure_demand


def test_metric_queries_only_queued_and_running():
    conn = MagicMock()
    conn.execute.return_value.fetchone.return_value = (7, 3)
    assert measure_demand(conn) == (7, 3)
    sql = " ".join(conn.execute.call_args.args[0].split())
    assert "count(*) FILTER (WHERE state = 'queued')" in sql
    assert "count(*) FILTER (WHERE state = 'running')" in sql
    assert sql.endswith("FROM task_instance WHERE state IN ('queued', 'running')")
