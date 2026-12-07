# Calango Pipeline

Pipeline de ingestão da FakeStore API para Postgres, orquestrado pelo Apache Airflow 3 com CeleryExecutor, com workers fixos, workers dinâmicos e escala automática de 1 a 5 workers.

> [!IMPORTANT]
> ## 📄 Relatório de entrega — Atividade 02: Airflow Distribuído
> **[Ler no GitHub (Markdown)](docs/report/relatorio.md)** · **[Baixar o PDF](docs/report/relatorio.pdf)**
>
> Arquitetura, decisões, evidências de cada etapa (prints do Airflow, do Flower e dos terminais) e a análise da escala automática no pico simulado.

![Arquitetura](docs/report/img/00-arquitetura.png)

## O que o projeto faz

- A DAG `marketplace_ingestion` (TaskFlow API) coleta **users**, **products** e **carts** em paralelo e grava num Postgres dedicado com upsert idempotente.
- O Airflow roda distribuído: o **control plane** e os **workers** ficam em projetos Docker Compose separados, ligados pela rede `calango-airflow-net`.
- Os workers podem ser **3 fixos**, **dinâmicos** (`--scale`) ou controlados pelo **autoscaler**. O autoscaler mede as tasks `queued` + `running` e ajusta entre 1 e 5 workers, drenando cada worker antes de removê-lo.

## Estrutura

```
src/calango/         pacote Python (src layout)
  config.py          configuração tipada com pydantic-settings
  extract/           cliente da FakeStore API
  storage/           schema e carga idempotente no Postgres
  autoscaler/        política de escala, drenagem e loop do autoscaler
dags/                DAG marketplace_ingestion
compose/             control-plane, workers-fixed, workers-dynamic, autoscaler, airflow-common
docker/              imagens do Airflow e do autoscaler
scripts/             simulação de pico, gráfico da linha do tempo, carga local, geração de segredos
tests/               testes unitários e de integração
docs/runbook.md      roteiro detalhado de execução, fase a fase
docs/report/         relatório de entrega e evidências
```

## Pré-requisitos

- **Docker Desktop**, ou Docker Engine com Compose v2, com cerca de **4 GB de memória** livres para o ambiente com 5 workers.
- **[uv](https://docs.astral.sh/uv/)**: instala o Python 3.12 do projeto automaticamente.
- **Portas livres:** `8080` (Airflow), `5555` (Flower) e `5433` (Postgres de dados).
- **Shell:** os comandos são para bash ou zsh. No Windows, use o WSL ou o Git Bash.

## Configuração

Na raiz do repositório:

```sh
cp .env.example .env
uv sync
```

O `.env.example` já vem com valores que funcionam localmente. Edite o `.env` só se alguma porta estiver ocupada. Os segredos do exemplo são apenas para desenvolvimento local: para outro ambiente, gere novos com `uv run python scripts/generate_secrets.py`.

Todos os comandos `docker compose` abaixo rodam **da raiz** e usam `--env-file .env`.

## Execução

### 1. Control plane

```sh
docker compose --env-file .env -f compose/control-plane.yaml build airflow-scheduler
docker compose --env-file .env -f compose/control-plane.yaml up -d --wait --wait-timeout 180
docker compose --env-file .env -f compose/control-plane.yaml ps -a
```

Os 8 serviços devem ficar `healthy`, e o `airflow-init` deve terminar com `Exited (0)`.

- **Airflow:** <http://localhost:8080> (usuário `airflow`, senha `airflow`)
- **Flower:** <http://localhost:5555>

### 2. Três workers fixos

Em outro terminal:

```sh
docker compose --env-file .env -f compose/workers-fixed.yaml up -d --wait --wait-timeout 120
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags unpause marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags trigger --run-id teste-1 marketplace_ingestion
```

Para destruir os workers fixos, com a DAG pausada e sem execuções em andamento:

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags pause marketplace_ingestion
docker compose --env-file .env -f compose/workers-fixed.yaml down
```

### 3. Workers dinâmicos

```sh
docker compose --env-file .env -f compose/workers-dynamic.yaml up -d --scale airflow-worker=5
# Com a DAG pausada e os workers ociosos, reduza sem derrubar os serviços:
docker compose --env-file .env -f compose/workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2
```

O `--scale` escolhe os containers a remover sem saber se estão ocupados. Por isso, só reduza com os workers ociosos. Antes de passar para o autoscaler, derrube os dinâmicos:

```sh
docker compose --env-file .env -f compose/workers-dynamic.yaml down
```

### 4. Autoscaler

```sh
docker compose --env-file .env -f compose/autoscaler.yaml build
docker compose --env-file .env -f compose/autoscaler.yaml up -d
docker compose --env-file .env -f compose/autoscaler.yaml logs -f autoscaler
```

Em repouso, ele mantém 1 worker e registra `HOLD` a cada 10 s. Enquanto estiver ativo, ele é o único responsável por criar e remover workers: não use `--scale` manualmente.

### 5. Simulação de pico

Com o autoscaler rodando, num terceiro terminal:

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags unpause marketplace_ingestion
uv run python scripts/simulate_peak.py --runs 5 --delay-seconds 20
```

O script dispara 5 execuções simultâneas, com 20 s por coleta. Ele acompanha as execuções até o fim e retorna erro se alguma falhar. Nos logs do autoscaler, veja a subida até 5 workers e, depois de 60 s de demanda baixa, a descida um a um até 1.

Para gerar o gráfico de capacidade e demanda:

```sh
timeline_dir=$(mktemp -d)
docker compose --env-file .env -f compose/autoscaler.yaml cp \
  autoscaler:/var/lib/calango-autoscaler/autoscaler_timeline.csv "$timeline_dir/"
uv run python scripts/plot_timeline.py "$timeline_dir/autoscaler_timeline.csv" \
  --output "$timeline_dir/timeline.png"
```

Sem `--output`, o gráfico substitui o `docs/report/img/07-autoscaler-timeline.png` usado no relatório.

### 6. Encerrar

A ordem importa: primeiro o autoscaler e os workers, por último o control plane, que é o dono da rede.

```sh
docker compose --env-file .env -f compose/autoscaler.yaml down
docker compose --env-file .env -f compose/workers-dynamic.yaml down
docker compose --env-file .env -f compose/control-plane.yaml down -v   # -v apaga os dados
```

O roteiro completo, com as saídas esperadas e as verificações de cada fase, está em [`docs/runbook.md`](docs/runbook.md).

## Testes e qualidade

```sh
uv run ruff check .
uv run ruff format --check .
uv run pytest -m "not integration"
```

Testes da DAG, que precisam do Airflow instalado localmente:

```sh
uv sync --group airflow
uv run --group airflow pytest tests/dags
```

Testes de integração, que precisam do Postgres de dados no ar (porta `5433`):

```sh
uv run pytest -m integration
```

O grupo `airflow` aplica as versões do arquivo oficial de constraints do Airflow para Python 3.12, em `tool.uv.constraint-dependencies`. Ao atualizar o Airflow, atualize essas constraints e regenere o `uv.lock`.