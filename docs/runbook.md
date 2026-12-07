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

## Fase 3 — Control plane com CeleryExecutor

Na raiz do repositório, copie o exemplo se ainda não houver um `.env`. Se ele
veio da Fase 2.5, atualize `CALANGO_DB_NAME` para `marketplace`. O Postgres cria
esse banco na primeira inicialização do volume.

```sh
cp -n .env.example .env
docker compose --env-file .env -f compose/control-plane.yaml config --quiet
docker compose --env-file .env -f compose/control-plane.yaml build airflow-scheduler
docker compose --env-file .env -f compose/control-plane.yaml up -d --wait --wait-timeout 180
docker compose --env-file .env -f compose/control-plane.yaml ps -a
```

Espere oito serviços saudáveis e `airflow-init` com `Exited (0)`. Salve o print
do terminal em `docs/report/img/03-control-plane-up.png`.

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler airflow dags list
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler airflow dags list-import-errors
docker compose --env-file .env -f compose/control-plane.yaml run --rm --no-deps \
  --volume "$PWD/tests:/opt/airflow/tests:ro" airflow-scheduler bash -ec '
    uv pip install --no-cache --target /tmp/calango-test-tools \
      --constraint "$HOME/constraints.txt" pytest
    PYTHONPATH=/tmp/calango-test-tools python -m pytest tests/dags
  '
curl -fsS http://localhost:8080/api/v2/monitor/health
curl -fsS http://localhost:5555/healthcheck
```

A listagem deve mostrar `marketplace_ingestion`, a lista de erros deve estar vazia
e os três testes da DAG devem passar. O contêiner descartável instala o pytest em
`/tmp` e monta os testes somente para essa verificação. Acesse http://localhost:8080 com o usuário e
a senha de admin do `.env` (padrão local `airflow` / `airflow`). Salve a listagem
da DAG em `docs/report/img/03-airflow-ui-dags.png`. Abra http://localhost:5555 e
salve a tela sem workers em `docs/report/img/03-flower-sem-workers.png`.

Os próximos composes reutilizarão a rede externa `calango-airflow-net`, o volume
externo `calango-airflow-logs` e a imagem `calango-airflow:${AIRFLOW_VERSION}`.
Os workers usarão `http://airflow-apiserver:8080/execution/` e as mesmas chaves
Fernet, da API e JWT do `.env`.

Para encerrar o control plane preservando os volumes, use:

```sh
docker compose --env-file .env -f compose/control-plane.yaml down
```

Referências oficiais do Airflow 3.4.0: [Compose de referência][airflow-compose],
[customização da imagem][airflow-image] e [referência de configuração][airflow-config].

[airflow-compose]: https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml
[airflow-image]: https://airflow.apache.org/docs/docker-stack/build.html#customizing-the-image
[airflow-config]: https://airflow.apache.org/docs/apache-airflow/3.4.0/configurations-ref.html

## Fase 4 — Três workers fixos

Com o control plane saudável, abra outro terminal na raiz do repositório:

```sh
docker compose --env-file .env -f compose/workers-fixed.yaml config --quiet
docker compose --env-file .env -f compose/workers-fixed.yaml up -d --wait --wait-timeout 120
docker compose --env-file .env -f compose/workers-fixed.yaml ps
docker compose --env-file .env -f compose/workers-fixed.yaml exec airflow-worker-1 \
  celery --app airflow.providers.celery.executors.celery_executor.app inspect ping
```

Devem aparecer três contêineres saudáveis e três respostas `pong`, de
`celery@worker-1` a `celery@worker-3`. Salve o terminal em
`docs/report/img/04-workers-fixos-up.png`. No Flower, em http://localhost:5555,
salve a lista dos três nós online em `docs/report/img/04-flower-3-workers.png`.
O padrão `WORKER_CONCURRENCY=2` limita cada nó a duas tasks simultâneas.
Isso ajuda a observar a distribuição da carga e, nas próximas fases, o efeito da escala.

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags unpause marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags trigger --run-id fase4-validacao-1 \
  --conf '{"simulated_delay_seconds":10}' marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow tasks states-for-dag-run marketplace_ingestion fase4-validacao-1
```

Use IDs inéditos ao repetir o procedimento. Aguarde as quatro tasks ficarem
em `success`. Na UI do Airflow, abra o Graph da execução e salve
`docs/report/img/04-airflow-graph.png`. Abra o log de uma task de coleta,
localize `worker=worker-N` e salve `docs/report/img/04-log-task-worker.png`.
No Flower, abra **Tasks** e capture a coluna **Worker** em
`docs/report/img/04-flower-tasks-por-worker.png`.

Faça a consulta abaixo após a primeira execução. Dispare a DAG novamente com
`--run-id fase4-validacao-2`, aguarde as quatro tasks em `success` e repita a consulta.
Com o mesmo conjunto de IDs na origem, as contagens devem permanecer iguais.
Na validação, as duas consultas retornaram 10 usuários, 20 produtos e 7 carrinhos.
Salve as contagens em `docs/report/img/04-dados-gravados.png`.

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec postgres-data \
  psql -U postgres -d marketplace -c '
SELECT (SELECT count(*) FROM marketplace.users) AS users,
       (SELECT count(*) FROM marketplace.products) AS products,
       (SELECT count(*) FROM marketplace.carts) AS carts;'
```

Após as execuções terminarem, pause a DAG para evitar novos agendamentos durante
a desmontagem do pool e remova os workers:

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags pause marketplace_ingestion
docker compose --env-file .env -f compose/workers-fixed.yaml down
docker compose --env-file .env -f compose/workers-fixed.yaml ps -a
docker compose --env-file .env -f compose/control-plane.yaml ps -a
```

A listagem dos workers deve ficar vazia, e o control plane deve continuar saudável.
Salve o terminal em `docs/report/img/04-workers-fixos-down.png` e a tela do Flower
com os nós offline em `docs/report/img/04-flower-workers-offline.png`.

## Fase 5 — Workers dinâmicos

Com o control plane saudável, confirme que o projeto de workers está vazio.
Os modos fixo e dinâmico usam o mesmo projeto `calango-workers` e devem ser
executados separadamente. O modo fixo usa `extends` para herdar a configuração
do serviço dinâmico e acrescenta apenas os hostnames e aliases próprios.

```sh
docker compose --env-file .env -f compose/workers-fixed.yaml ps -a
docker compose --env-file .env -f compose/workers-dynamic.yaml config --quiet
docker compose --env-file .env -f compose/workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose --env-file .env -f compose/workers-dynamic.yaml ps
docker compose --env-file .env -f compose/workers-dynamic.yaml exec airflow-worker \
  celery --app airflow.providers.celery.executors.celery_executor.app inspect ping
```

Se o pool fixo ainda estiver ativo, encerre-o seguindo a Fase 4 antes de subir
o dinâmico. Espere cinco réplicas saudáveis e cinco respostas `pong`. Salve
`docs/report/img/05-scale-5-terminal.png` e, no Flower, salve
`docs/report/img/05-flower-5-workers.png` com cinco nós online.

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags unpause marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags trigger --run-id fase5-validacao marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow tasks states-for-dag-run marketplace_ingestion fase5-validacao
```

Use um ID inédito ao repetir. Aguarde as quatro tasks em `success` e salve
o Graph em `docs/report/img/05-airflow-graph.png`.

Antes de reduzir, pause a DAG para evitar novos agendamentos, confirme que
nenhum run está em `running` ou `queued` e que todos os workers retornam listas
vazias em `inspect active` e `inspect reserved`. Se houver trabalho, aguarde
a conclusão e confira novamente. O `--scale` escolhe os contêineres a remover
sem consultar se estão ocupados. A Fase 6 tratará a drenagem antes da remoção.

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags pause marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags list-runs marketplace_ingestion
docker compose --env-file .env -f compose/workers-dynamic.yaml exec airflow-worker \
  celery --app airflow.providers.celery.executors.celery_executor.app inspect active
docker compose --env-file .env -f compose/workers-dynamic.yaml exec airflow-worker \
  celery --app airflow.providers.celery.executors.celery_executor.app inspect reserved
```

Registre os IDs e os horários de início antes e depois da redução:

```sh
docker inspect --format '{{.Id}} {{.State.StartedAt}}' \
  $(docker compose --env-file .env -f compose/workers-dynamic.yaml ps -q)
docker compose --env-file .env -f compose/workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2
docker inspect --format '{{.Id}} {{.State.StartedAt}}' \
  $(docker compose --env-file .env -f compose/workers-dynamic.yaml ps -q)
docker compose --env-file .env -f compose/control-plane.yaml ps
```

Devem restar dois workers com os mesmos IDs e horários de início registrados
antes da redução, e o control plane deve continuar saudável. Salve
`docs/report/img/05-scale-2-terminal.png` e, quando o Flower mostrar dois nós
online, salve `docs/report/img/05-flower-2-workers.png`.

## Fase 6 — Autoscaler

Com o control plane saudável, comece com a DAG pausada e o projeto
`calango-workers` vazio. Se houver um pool das Fases 4 ou 5, confirme que
as execuções terminaram e que `inspect active` e `inspect reserved` estão
vazios em todos os nós. Encerre o pool com `down` no arquivo que o iniciou.
Enquanto o autoscaler estiver ativo, ele é o único responsável por alterar
o pool. O serviço acessa o socket do Docker e deve ser executado apenas no
ambiente local de confiança.

```sh
docker compose --env-file .env -f compose/autoscaler.yaml config --quiet
docker compose --env-file .env -f compose/control-plane.yaml build airflow-scheduler
docker compose --env-file .env -f compose/autoscaler.yaml build
docker compose --env-file .env -f compose/autoscaler.yaml up -d
docker compose --env-file .env -f compose/autoscaler.yaml logs -f autoscaler
```

O primeiro ciclo sem trabalho cria um worker. Aguarde uma linha com
`queued=0`, `running=0`, um worker atual e decisão `HOLD`. No Flower, confirme um
nó online. Salve o log e o Flower em `docs/report/img/06-autoscaler-repouso.png`.

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags unpause marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags trigger --run-id fase6-validacao \
  --conf '{"simulated_delay_seconds":20}' marketplace_ingestion
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow tasks states-for-dag-run marketplace_ingestion fase6-validacao
docker compose --env-file .env -f compose/autoscaler.yaml exec autoscaler \
  tail -n 15 /var/lib/calango-autoscaler/autoscaler_timeline.csv
```

Use um ID inédito ao repetir. Com três tasks de coleta e concorrência 2,
espere uma subida de 1 para 2 workers. As quatro tasks devem terminar em
`success`. Após 60 segundos contínuos de demanda baixa, espere a drenagem
de um nó e o retorno ao `HOLD` com um worker. O CSV fica no volume
`calango-autoscaler-timeline` e registra as mesmas colunas do log de ciclo.

A métrica consulta `queued` e `running` no Postgres de metadados. Uma tarefa
reservada pelo Celery deixa de aparecer na lista do Redis, mas continua
ocupando capacidade. Antes de reduzir, o autoscaler cancela o consumo de
`default` apenas no nó escolhido, confirma que não há filas consumidas nem
trabalho agendado, reservado ou ativo, e só então para e remove esse contêiner
específico. Ao expirar o prazo, tenta restaurar o consumo e adia a remoção.

Para encerrar a validação, pause a DAG e pare o autoscaler. O worker restante
continua disponível. Se também for encerrar o pool, faça isso apenas após
confirmar que o Celery está ocioso.

```sh
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags pause marketplace_ingestion
docker compose --env-file .env -f compose/autoscaler.yaml stop autoscaler
```

## Fase 7 — Pico de Black Friday

Com o control plane e o autoscaler ativos, confirme que o pool está em
`HOLD` com um worker e que a DAG não tem runs em `running` ou `queued`.
Abra o Flower em http://localhost:5555 e capture o worker online em
`docs/report/img/07-antes-pico-flower.png`. Abra também o Grid da DAG no Airflow
e acompanhe os logs do autoscaler em outro terminal:

```sh
docker compose --env-file .env -f compose/autoscaler.yaml logs -f autoscaler
```

Na raiz do repositório, guarde o timestamp da última amostra de repouso no
mesmo terminal que será usado para gerar o gráfico. Em seguida, ative a DAG
e dispare o lote:

```sh
timeline_from=$(docker compose --env-file .env -f compose/autoscaler.yaml exec -T autoscaler \
  tail -n 1 /var/lib/calango-autoscaler/autoscaler_timeline.csv | cut -d, -f1)
docker compose --env-file .env -f compose/control-plane.yaml exec airflow-scheduler \
  airflow dags unpause marketplace_ingestion
uv run python scripts/simulate_peak.py --runs 5 --delay-seconds 20
```

O script autentica na API REST v2 pelo endpoint `/auth/token` com as
credenciais locais do admin. As requisições de disparo são concorrentes
e compartilham o mesmo token. A API também fornece o estado das runs e
das tasks durante a validação. Cada chamada do script usa IDs inéditos.
Capture os cinco disparos em `docs/report/img/07-disparo-terminal.png`.

Durante o pico, capture:

- `docs/report/img/07-autoscaler-subindo.png` quando o log mostrar `SCALE_UP`.
- `docs/report/img/07-flower-pico.png` com vários nós online, normalmente cinco com concorrência 2.
- `docs/report/img/07-airflow-grid-pico.png` enquanto as cinco runs do lote estiverem em paralelo.

Quando o script terminar, espere cinco runs em `success`, com zero tasks com
falha e zero com retry. Salve a saída em `docs/report/img/07-resumo-script.png`.
Abra o Graph de uma das runs e capture as quatro tasks verdes em
`docs/report/img/07-airflow-graph-sem-falhas.png`.

Depois do cooldown de 60 segundos, a redução acontece um worker por ciclo.
Capture as linhas de drenagem e `SCALE_DOWN` em
`docs/report/img/07-autoscaler-descendo.png`. Quando o log voltar a `HOLD`
com um worker, capture o Flower em `docs/report/img/07-flower-pos-pico.png`.

Exporte o CSV a partir do volume e gere o gráfico com a janela que começa
na amostra de repouso guardada antes do disparo:

```sh
timeline_dir=$(mktemp -d)
docker compose --env-file .env -f compose/autoscaler.yaml cp \
  autoscaler:/var/lib/calango-autoscaler/autoscaler_timeline.csv \
  "$timeline_dir/autoscaler_timeline.csv"
uv run python scripts/plot_timeline.py "$timeline_dir/autoscaler_timeline.csv" \
  --since "$timeline_from"
```

O gráfico sai em `docs/report/img/07-autoscaler-timeline.png`. Deve mostrar
o pico de demanda, a subida do pool até cinco e o retorno gradual a um.
