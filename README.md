# Calango Pipeline

Pipeline acadêmico de marketplace, preparado para execução distribuída com Apache Airflow.

## Instalação

```sh
cp .env.example .env
uv sync
```

Execute os comandos a partir da raiz. Os padrões do `.env` atendem ao desenvolvimento
local. Edite o arquivo se houver conflito de porta ou se estiver configurando outro ambiente.
Variáveis exportadas têm precedência sobre o arquivo na aplicação.

Nas fases de infraestrutura, execute sempre `docker compose --env-file .env -f compose/…`
da raiz. Os serviços receberão as variáveis com `env_file: ../.env`, com
`CALANGO_DB_HOST` e `CALANGO_DB_PORT` sobrescritos para o serviço de dados e a porta interna.
O Compose usará `CALANGO_DB_PORT` para publicar a porta no host.

Para gerar credenciais para outro ambiente, execute `uv run python scripts/generate_secrets.py`
e substitua as linhas correspondentes no `.env`.

## Qualidade

```sh
uv run pytest
uv run ruff check .
uv run ruff format --check .
```

## Testes da DAG

```sh
uv sync --group airflow
uv run --group airflow pytest -m "not integration"
```

O grupo `airflow` é opcional. O uv aplica em `tool.uv.constraint-dependencies` as
versões do arquivo oficial de constraints para Python 3.12 que aparecem no grafo
do projeto. Ao atualizar o Airflow, atualize essas constraints e regenere `uv.lock`.
