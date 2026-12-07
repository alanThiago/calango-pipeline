from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import MagicMock
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from calango import storage
from calango.config import ApiSettings, DatabaseSettings, Settings, get_settings
from calango.extract import Entity
from calango.storage import ensure_schema, load_entity


def test_schema_and_upsert_sql():
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    ensure_schema(conn)
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert cursor.execute.call_args_list[0].args == (
        "SELECT pg_advisory_xact_lock(%s)",
        (storage.SCHEMA_LOCK_KEY,),
    )
    assert statements[1].as_string() == 'CREATE SCHEMA IF NOT EXISTS "marketplace"'
    assert len(statements) == 5
    for entity, statement in zip(Entity, statements[2:], strict=True):
        assert f'CREATE TABLE IF NOT EXISTS "marketplace"."{entity}"' in statement.as_string()

    record = {"id": 42, "title": "produto"}
    assert load_entity(conn, Entity.PRODUCTS, [record]) == 1
    query, rows = cursor.executemany.call_args.args
    assert 'INSERT INTO "marketplace"."products"' in query.as_string()
    assert "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload" in query.as_string()
    assert "updated_at = now()" in query.as_string()
    assert rows[0][0] == 42
    assert rows[0][1].obj == record
    assert conn.transaction.call_count == 2
    assert conn.transaction.return_value.__exit__.call_count == 2


def test_extract_and_load_summary(monkeypatch):
    connect = MagicMock()
    fetch = MagicMock(return_value=[{"id": 1}])
    settings = Settings(
        api=ApiSettings(_env_file=None),
        database=DatabaseSettings(_env_file=None, host="example.test"),
    )
    monkeypatch.setattr(storage, "get_settings", lambda: settings)
    monkeypatch.setattr(storage, "connect", connect)
    monkeypatch.setattr(storage, "fetch_entity_with_settings", fetch)

    assert storage.extract_and_load(Entity.CARTS) == {"entity": "carts", "records": 1}
    fetch.assert_called_once_with(Entity.CARTS, settings.api)
    assert conninfo_to_dict(connect.call_args.args[0])["host"] == "example.test"
    connect.return_value.__exit__.assert_called_once()


def _connect_postgres():
    try:
        return psycopg.connect(get_settings().database.conninfo, connect_timeout=3)
    except psycopg.OperationalError as exc:
        if "connection refused" in str(exc).lower():
            pytest.skip("Postgres de dados indisponível: conexão recusada")
        raise


@pytest.mark.integration
def test_concurrent_schema_creation(monkeypatch):
    schema = f"calango_test_{uuid4().hex}"
    monkeypatch.setattr(storage, "SCHEMA", schema)
    barrier = Barrier(3)

    def create():
        with _connect_postgres() as conn:
            barrier.wait(timeout=10)
            ensure_schema(conn)

    with _connect_postgres() as observer:
        assert observer.execute("SELECT to_regnamespace(%s)", (schema,)).fetchone() == (None,)
        try:
            with ThreadPoolExecutor(max_workers=3) as pool:
                futures = [pool.submit(create) for _ in range(3)]
                for future in futures:
                    future.result(timeout=20)
            tables = observer.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = %s", (schema,)
            ).fetchall()
            assert {name for (name,) in tables} == set(Entity)
        finally:
            observer.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema))
            )


@pytest.mark.integration
@pytest.mark.parametrize("entity", list(Entity))
def test_marketplace_upsert(entity):
    with _connect_postgres() as conn, conn.transaction(force_rollback=True):
        ensure_schema(conn)
        ensure_schema(conn)
        table = sql.Identifier("marketplace", entity.value)
        read = sql.SQL("SELECT payload, ingested_at FROM {} WHERE id = %s").format(table)
        record = {"id": -1, "value": "original"}
        assert load_entity(conn, entity, [record]) == 1
        first = conn.execute(read, (-1,)).fetchall()
        assert len(first) == 1
        assert first[0][0] == record
        assert load_entity(conn, entity, [record]) == 1
        assert conn.execute(read, (-1,)).fetchall() == first

        changed = {**record, "value": "atualizado"}
        assert load_entity(conn, entity, [changed]) == 1
        assert conn.execute(read, (-1,)).fetchall() == [(changed, first[0][1])]
