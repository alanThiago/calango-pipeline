import os
from unittest.mock import MagicMock

import psycopg
import pytest
from psycopg import sql

from calango import storage
from calango.extract import Entity
from calango.storage import ensure_schema, load_entity


def test_schema_and_upsert_sql():
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    ensure_schema(conn)
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert statements[0] == "CREATE SCHEMA IF NOT EXISTS marketplace"
    assert len(statements) == 4
    for entity, statement in zip(Entity, statements[1:], strict=True):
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
    monkeypatch.setenv("CALANGO_DB_URL", "postgresql://example.test/db")
    monkeypatch.setattr(storage, "connect", connect)
    monkeypatch.setattr(storage, "fetch_entity", fetch)

    assert storage.extract_and_load(Entity.CARTS) == {"entity": "carts", "records": 1}
    fetch.assert_called_once_with(Entity.CARTS)
    connect.assert_called_once_with("postgresql://example.test/db")
    connect.return_value.__exit__.assert_called_once()


@pytest.mark.integration
@pytest.mark.parametrize("entity", list(Entity))
def test_marketplace_upsert(entity):
    db_url = os.getenv("CALANGO_DB_URL")
    if not db_url:
        pytest.skip("CALANGO_DB_URL não definida; Postgres real indisponível")

    with psycopg.connect(db_url) as conn, conn.transaction(force_rollback=True):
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
