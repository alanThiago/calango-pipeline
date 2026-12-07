"""Pipeline storage package."""

from collections.abc import Iterable

from psycopg import Connection, connect, sql
from psycopg.types.json import Jsonb

from calango.config import get_settings
from calango.extract import Entity, fetch_entity_with_settings

SCHEMA = "marketplace"
# Fixed PostgreSQL advisory lock key reserved for Calango marketplace DDL.
SCHEMA_LOCK_KEY = 0x43414C414E474F


def ensure_schema(conn: Connection) -> None:
    """Create the marketplace tables if needed."""
    with conn.transaction(), conn.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK_KEY,))
        cursor.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
        for entity in Entity:
            cursor.execute(
                sql.SQL("""
                    CREATE TABLE IF NOT EXISTS {} (
                        id integer PRIMARY KEY,
                        payload jsonb NOT NULL,
                        ingested_at timestamptz NOT NULL DEFAULT now(),
                        updated_at timestamptz NOT NULL DEFAULT now()
                    )
                """).format(sql.Identifier(SCHEMA, entity.value))
            )


def load_entity(conn: Connection, entity: Entity, records: Iterable[dict]) -> int:
    """Upsert one collection atomically and count processed records."""
    query = sql.SQL("""
        INSERT INTO {} (id, payload) VALUES (%s, %s)
        ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = now()
    """).format(sql.Identifier(SCHEMA, entity.value))
    rows = [(record["id"], Jsonb(record)) for record in records]
    with conn.transaction(), conn.cursor() as cursor:
        cursor.executemany(query, rows)
    return len(rows)


def extract_and_load(entity: Entity) -> dict:
    """Ingest one entity and return a small, JSON-serializable summary."""
    settings = get_settings()
    records = fetch_entity_with_settings(entity, settings.api)
    with connect(settings.database.conninfo) as conn:
        ensure_schema(conn)
        count = load_entity(conn, entity, records)
    return {"entity": entity.value, "records": count}
