# Calango Pipeline

Pipeline acadêmico de marketplace, preparado para execução distribuída com Apache Airflow.

## Instalação

```sh
uv sync
```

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
