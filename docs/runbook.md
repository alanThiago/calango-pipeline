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
  -e POSTGRES_PASSWORD=calango-local -e POSTGRES_DB=marketplace \
  -p 127.0.0.1:5433:5432 postgres:16
docker exec calango-fase1-pg pg_isready -U postgres
```

Repita o comando `pg_isready` até aparecer `accepting connections`. Depois execute:

```sh
cp -n .env.example .env
uv run pytest -m integration
uv run python scripts/run_ingestion_local.py
uv run python scripts/run_ingestion_local.py
docker exec calango-fase1-pg psql -U postgres -d marketplace -c '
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

## Fase 2.5 — Configuração centralizada

Na raiz de uma cópia limpa do repositório:

```sh
cp .env.example .env
uv run python -c "from calango.config import get_settings; print(get_settings())"
uv run --group airflow pytest -m "not integration"
```

A configuração deve carregar com a senha mascarada. Salve o print em
`docs/report/img/fase2-5-settings.png`. Use os valores do exemplo localmente e edite
o arquivo se houver conflito de porta ou se estiver configurando outro ambiente.
Variáveis exportadas prevalecem sobre o arquivo. Em testes que alteram o ambiente,
chame `get_settings.cache_clear()` antes de recarregar a configuração e após o teste.

Nos próximos composes, passe `--env-file .env` em todos os comandos executados da raiz.
Os arquivos em `compose/` usarão `env_file: ../.env` para enviar os valores aos serviços
e `environment` para sobrescrever `CALANGO_DB_HOST` com o nome do serviço de dados
e `CALANGO_DB_PORT` com a porta interna. O mapeamento da porta publicada usa
`${CALANGO_DB_PORT}` do arquivo na raiz.

Para gerar novos segredos, use `uv run python scripts/generate_secrets.py` e cole as
linhas correspondentes no `.env` do ambiente de destino. Trate a saída como credencial.
