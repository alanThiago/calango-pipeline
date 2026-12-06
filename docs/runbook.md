# Runbook — Calango Pipeline

## Fase 0

```sh
uv sync
uv run pytest
```

## Fase 1 — Ingestão local

Na raiz do repositório, execute:

```sh
uv sync
uv run ruff check .
uv run ruff format --check .
uv run pytest -m "not integration"
```

Suba um Postgres descartável com Docker. A senha abaixo é exclusiva desse teste local.

```sh
docker run --rm -d --name calango-fase1-pg \
  -e POSTGRES_PASSWORD=calango-local -p 127.0.0.1:5433:5432 postgres:16
docker exec calango-fase1-pg pg_isready -U postgres
```

Repita o comando `pg_isready` até aparecer `accepting connections`. Depois execute:

```sh
export CALANGO_DB_URL=postgresql://postgres:calango-local@127.0.0.1:5433/postgres
uv run pytest -m integration
uv run python scripts/run_ingestion_local.py
uv run python scripts/run_ingestion_local.py
docker exec calango-fase1-pg psql -U postgres -c '
SELECT (SELECT count(*) FROM marketplace.users) AS users,
       (SELECT count(*) FROM marketplace.products) AS products,
       (SELECT count(*) FROM marketplace.carts) AS carts;'
```

Espere três testes de integração aprovados e um resumo JSON por entidade em cada execução.
As contagens do banco devem corresponder aos resumos se a API devolver os mesmos registros
nas duas execuções. As contagens observadas na validação foram 10, 20 e 7.
Salve um print dos testes em `docs/report/img/fase1-integracao.png` e um da carga e das
contagens em `docs/report/img/fase1-ingestao.png`.

```sh
docker stop calango-fase1-pg
unset CALANGO_DB_URL
```

## Fase 2 — DAG de ingestão

Na raiz do repositório, execute:

```sh
uv sync --group airflow
uv run --group airflow ruff check .
uv run --group airflow ruff format --check .
uv run --group airflow pytest -m "not integration" -v
```

Os três testes da DAG devem passar. O parse verifica o grafo de tarefas, a configuração
de agendamento e a ausência de dependências declaradas por operadores explícitos.
Salve o print da saída em `docs/report/img/fase2-integridade-dag.png`.
