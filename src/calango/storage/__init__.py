"""Pipeline storage package."""

import os
from collections.abc import Iterable

from psycopg import Connection, connect, sql
from psycopg.types.json import Jsonb

from calango.extract import Entity, fetch_entity


def ensure_schema(conn: Connection) -> None:
    """Create the marketplace tables if needed."""
    with conn.transaction(), conn.cursor() as cursor:
        cursor.execute("CREATE SCHEMA IF NOT EXISTS marketplace")
        for entity in Entity:
            cursor.execute(
                sql.SQL("""
                    CREATE TABLE IF NOT EXISTS {} (
                        id integer PRIMARY KEY,
                        payload jsonb NOT NULL,
                        ingested_at timestamptz NOT NULL DEFAULT now(),
                        updated_at timestamptz NOT NULL DEFAULT now()
                    )
                """).format(sql.Identifier("marketplace", entity.value))
            )


def load_entity(conn: Connection, entity: Entity, records: Iterable[dict]) -> int:
    """Upsert one collection atomically and count processed records."""
    query = sql.SQL("""
        INSERT INTO {} (id, payload) VALUES (%s, %s)
        ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = now()
    """).format(sql.Identifier("marketplace", entity.value))
    rows = [(record["id"], Jsonb(record)) for record in records]
    with conn.transaction(), conn.cursor() as cursor:
        cursor.executemany(query, rows)
    return len(rows)


def extract_and_load(entity: Entity) -> dict:
    """Ingest one entity and return a small, JSON-serializable summary."""
    db_url = os.getenv("CALANGO_DB_URL")
    if not db_url:
        raise RuntimeError("CALANGO_DB_URL must be set")
    records = fetch_entity(entity)
    with connect(db_url) as conn:
        ensure_schema(conn)
        count = load_entity(conn, entity, records)
    return {"entity": entity.value, "records": count}
