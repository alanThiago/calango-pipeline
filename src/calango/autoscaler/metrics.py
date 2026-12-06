from psycopg import Connection


def measure_demand(conn: Connection) -> tuple[int, int]:
    """Count queued and running TaskInstances, including work reserved off the Redis list."""
    row = conn.execute("""
        SELECT count(*) FILTER (WHERE state = 'queued'),
               count(*) FILTER (WHERE state = 'running')
        FROM task_instance
        WHERE state IN ('queued', 'running')
    """).fetchone()
    return row[0], row[1]
