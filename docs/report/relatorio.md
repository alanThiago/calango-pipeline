# Atividade 02 — Airflow Distribuído

**Pós-graduação em Engenharia de Inteligência Artificial e MLOps — IEC PUC Minas**<br>
**Disciplina:** Orquestração de Workflows · **Professor:** Reinaldo Carlos Mendes<br>
**Aluno:** Alan Oliveira · **Data:** 06/12/2026<br>
**Repositório:** <https://github.com/alanThiago/calango-pipeline>

## Sumário

1. [Contexto e objetivo](#1-contexto-e-objetivo)
2. [Requisitos atendidos](#2-requisitos-atendidos)
3. [Arquitetura](#3-arquitetura)
4. [Pipeline](#4-pipeline)
5. [Control plane](#5-control-plane)
6. [Execução com 3 workers fixos](#6-execução-com-3-workers-fixos)
7. [Destruição dos workers fixos](#7-destruição-dos-workers-fixos)
8. [Workers dinâmicos: 5 e depois 2](#8-workers-dinâmicos-5-e-depois-2)
9. [Escala automática](#9-escala-automática)
10. [Observações da execução](#10-observações-da-execução)
11. [Conclusão e limitações](#11-conclusão-e-limitações)

## 1. Contexto e objetivo

A Calango Investimentos adquiriu 70% de um marketplace e precisa tornar escalável o MVP que coleta dados por endpoint. Na primeira Black Friday após a aquisição, o volume de vendas foi 8 vezes maior que o normal, concentrado entre 20h e 23h. Com 2 workers fixos, as tasks ficaram mais de uma hora na fila e os relatórios chegaram atrasados à área de crédito. Manter 5 workers ligados o dia todo resolveria o pico, mas geraria custo sem retorno no resto do dia.

O objetivo foi construir no Apache Airflow um pipeline que coleta **Users**, **Products** e **Carts** da FakeStore API e grava num banco de dados, rodando num Airflow distribuído com **CeleryExecutor**, e fazer a capacidade de processamento acompanhar a demanda automaticamente, entre 1 e 5 workers, sem perder trabalho.

## 2. Requisitos atendidos

| Requisito do enunciado | Como foi atendido | Evidência |
|---|---|---|
| Capturar Users, Products e Carts da API | Três tasks de coleta chamam `/users`, `/products` e `/carts` | Seções 4 e 6 |
| Armazenar os dados em outra estrutura | Postgres dedicado (`postgres-data`), separado dos metadados, com upsert por entidade | Seção 4 e Figura 10 |
| Paralelizar a captura | As três tasks não dependem entre si e iniciam no mesmo instante | Figuras 7 e 9 |
| Estrutura distribuída com CeleryExecutor e 3 workers fixos | `compose/workers-fixed.yaml` com `worker-1`, `worker-2` e `worker-3` | Figuras 5 a 10 |
| Interromper e destruir os workers | `docker compose ... down` | Figuras 11 e 12 |
| Workers criados de forma dinâmica | `compose/workers-dynamic.yaml`, um único serviço replicado com `--scale` | Figuras 13 a 17 |
| Subir com 5 workers | `--scale airflow-worker=5` | Figuras 13 e 14 |
| Reduzir para 2 sem derrubar os serviços | `--no-recreate --scale airflow-worker=2` | Figuras 16 e 17 |
| Escala automática de 1 a 5 workers, sem perda de trabalho | Autoscaler próprio com drenagem segura | Seção 9 |
| Simular o pico com ao menos 5 execuções simultâneas e tasks de ~20 s | `scripts/simulate_peak.py --runs 5 --delay-seconds 20` | Figuras 20 a 29 |
| TaskFlow API, dependências pela chamada das funções | `@dag`/`@task` de `airflow.sdk`, sem `>>` | Seção 4 |
| XCom automático só com dados pequenos | Cada coleta retorna apenas `{"entity", "records"}` | Figura 8 |
| Timezone `America/Sao_Paulo` com pendulum, `start_date` e `catchup=False` | Definidos no `@dag` | Seção 4 |

## 3. Arquitetura

![Arquitetura da solução](img/00-arquitetura.png)\
*Figura 1 — Arquitetura: control plane, workers e autoscaler em projetos Docker Compose separados, ligados pela rede `calango-airflow-net`.*

Em produção, as partes de um Airflow distribuído ficam em máquinas diferentes. Aqui, cada "máquina" é um projeto Docker Compose separado no mesmo computador, todos ligados pela mesma rede Docker:

| Projeto Compose | Arquivo | Conteúdo |
|---|---|---|
| `calango-control` | `compose/control-plane.yaml` | Postgres de metadados, Postgres de dados, Redis, scheduler, dag-processor, api-server, triggerer e Flower |
| `calango-workers` | `compose/workers-fixed.yaml` | 3 workers fixos com hostname próprio |
| `calango-workers` | `compose/workers-dynamic.yaml` | 1 serviço de worker replicável com `--scale` |
| `calango-autoscaler` | `compose/autoscaler.yaml` | O autoscaler, com acesso ao Docker |

Caminho de uma task:

1. O scheduler identifica a task pronta e a publica na fila `default` do Redis. O scheduler não executa nada.
2. Um worker livre consome a mensagem. Todos os workers escutam a mesma fila, e é isso que distribui o trabalho.
3. O worker executa a task, reporta o estado ao api-server pela Execution API do Airflow 3 e grava os dados no Postgres de dados.

Workers e scheduler nunca conversam diretamente, só pela fila e pelo banco. Por isso um worker pode estar em qualquer máquina que alcance esses serviços.

**Configuração centralizada.** Toda a configuração vem de um único `.env` na raiz. A aplicação lê as variáveis com **pydantic-settings**, com tipos validados e senhas como `SecretStr`. As variáveis de conexão do Airflow, como broker, banco de metadados e Execution API, ficam num único arquivo, `compose/airflow-common.yaml`, herdado via `extends` pelo control plane, pelos workers e pelo autoscaler. Assim não há risco de um worker escutar um broker diferente do scheduler.

**Imagem.** A imagem parte da oficial do Airflow 3.4.0 com Python 3.12. O pacote do projeto (`src/calango`, em src layout) é instalado com uv, respeitando o arquivo oficial de constraints. As DAGs são copiadas para dentro da imagem, sem bind mount de código, para que qualquer worker em qualquer máquina tenha exatamente o mesmo código.

## 4. Pipeline

A DAG `marketplace_ingestion` usa a TaskFlow API. As dependências saem apenas da chamada das funções: as três coletas são argumentos de `summarize`, então rodam em paralelo e `summarize` espera as três.

```python
@dag(
    dag_id="marketplace_ingestion",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    schedule="0 0 * * *",
    catchup=False,
    max_active_runs=10,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    params={"simulated_delay_seconds": Param(0, type="integer", minimum=0)},
)
def marketplace_ingestion():
    @task
    def ingest(entity: str) -> dict:
        logger.info("entity=%s worker=%s", entity, socket.gethostname())
        time.sleep(get_current_context()["params"]["simulated_delay_seconds"])
        return extract_and_load(Entity(entity))

    @task
    def summarize(users: dict, products: dict, carts: dict) -> None: ...

    summarize(
        ingest.override(task_id="extract_load_users")(Entity.USERS.value),
        ingest.override(task_id="extract_load_products")(Entity.PRODUCTS.value),
        ingest.override(task_id="extract_load_carts")(Entity.CARTS.value),
    )
```

- **XCom pequeno.** Cada coleta grava os registros direto no banco e retorna só `{"entity": ..., "records": n}`. A lista de registros nunca passa pelo XCom.
- **Simulação de carga.** O parâmetro `simulated_delay_seconds` faz cada coleta esperar antes de chamar a API. Foi usado com 10 s na Fase 4 e com 20 s no pico.
- **Rastreabilidade.** Cada coleta registra no log o hostname do worker que a executou.
- **Coleta resiliente.** O cliente HTTP usa timeout, `User-Agent` próprio e retry com backoff exponencial e jitter para erros de rede, 429 e 5xx.

**Nova estrutura de armazenamento.** O enunciado pede que os dados deixem a esteira medalhão do MVP e passem a ser armazenados em outra estrutura, capaz de escalar. A escolha foi um **Postgres dedicado aos dados do marketplace** (`postgres-data`), separado do banco de metadados do Airflow (`postgres-meta`), pelos seguintes motivos:

- **Isolamento de carga:** um pico de gravação de vendas não disputa recursos com o banco que o scheduler e o autoscaler consultam a todo momento. Os dois também podem ser escalados, copiados em backup ou migrados de forma independente.
- **Escrita concorrente segura:** em vez de arquivos por camada (bronze, silver e gold), cada entidade é gravada numa tabela com chave primária, por meio de upsert transacional. Vários workers podem gravar ao mesmo tempo sem duplicar registros nem corromper o resultado, o que é exigido quando a capacidade passa a variar de 1 a 5 workers.
- **Fidelidade à origem:** o objeto completo da API é preservado em `jsonb`, sem perder campos. Camadas tratadas, como vendas por usuário ou produto para a área de crédito, podem ser construídas depois, em SQL, sobre essas tabelas.
- **Acesso por qualquer worker:** como o banco é um serviço de rede, qualquer worker, em qualquer máquina que alcance o Postgres, grava no mesmo destino. Isso é o que permite distribuir as tasks.

**Modelo de dados.** O schema `marketplace` no Postgres de dados tem uma tabela por entidade (`users`, `products`, `carts`), com `id` como chave primária, o objeto original em `payload jsonb` e as colunas `ingested_at` e `updated_at`. A carga é um **upsert** (`INSERT ... ON CONFLICT (id) DO UPDATE`) numa única transação, o que torna a reexecução **idempotente**. Como as três tasks paralelas criam o schema na primeira execução, a criação é serializada com um `pg_advisory_xact_lock`. Sem ele, `CREATE TABLE IF NOT EXISTS` simultâneos podem falhar no Postgres. Isso foi reproduzido em teste: sem o lock, o teste de criação concorrente falhou em 15 de 15 tentativas.

## 5. Control plane

O control plane sobe primeiro e cria a rede compartilhada. O serviço `airflow-init` migra o banco, cria o usuário administrador e termina.

![Subida do control plane](img/03-control-plane-up.png)\
*Figura 2 — Os 8 serviços do control plane `healthy` e o `airflow-init` com `Exited (0)`.*

![DAG carregada na interface do Airflow](img/03-airflow-ui-dags.png)\
*Figura 3 — DAG `marketplace_ingestion` carregada, com agendamento `0 0 * * *` e ainda sem execuções.*

![Flower sem workers](img/03-flower-sem-workers.png)\
*Figura 4 — Flower sem nenhum worker: o control plane agenda, mas não executa tasks.*

## 6. Execução com 3 workers fixos

Os workers sobem num segundo projeto Compose, em outro terminal, e entram na rede do control plane.

![Subida dos 3 workers fixos](img/04-workers-fixos-up.png)\
*Figura 5 — Os 3 workers fixos `Healthy` e respondendo `pong` ao `inspect ping` do Celery (`3 nodes online`).*

![Flower com 3 workers](img/04-flower-3-workers.png)\
*Figura 6 — Flower com `worker-1`, `worker-2` e `worker-3` online.*

A DAG foi disparada com `simulated_delay_seconds=10` (execução `fase4-validacao-1`):

![Graph da execução com 3 workers](img/04-airflow-graph.png)\
*Figura 7 — Graph da execução `fase4-validacao-1`: as três coletas em paralelo convergem para `summarize`, todas em `success`.*

![Log de uma task de coleta](img/04-log-task-worker.png)\
*Figura 8 — Log de `extract_load_users`: a linha 4 mostra `worker=worker-3`, e a linha 5 mostra o XCom retornado, apenas `{'entity': 'users', 'records': 10}`.*

![Tasks por worker no Flower](img/04-flower-tasks-por-worker.png)\
*Figura 9 — Flower, aba Tasks: as três coletas da `fase4-validacao-1`, recebidas às 00:34:26 (UTC), foram executadas uma em cada worker (`worker-1`, `worker-2` e `worker-3`).*

**Idempotência.** Os registros foram contados antes e depois de uma segunda execução da DAG (`fase4-validacao-2`):

![Contagens antes e depois da segunda execução](img/04-dados-gravados.png)\
*Figura 10 — 10 usuários, 20 produtos e 7 carrinhos antes e depois da segunda execução, cujas 4 tasks terminaram em `success`. Reexecutar não duplicou registros.*

## 7. Destruição dos workers fixos

Com as execuções terminadas e a DAG pausada, os workers foram parados e destruídos:

![Workers fixos removidos](img/04-workers-fixos-down.png)\
*Figura 11 — `down` remove os 3 workers. O projeto de workers fica vazio, e os serviços do control plane continuam `healthy`.*

![Flower com os workers offline](img/04-flower-workers-offline.png)\
*Figura 12 — Os 3 workers aparecem como Offline. No total, processaram 12 tasks, com 0 falhas.*

## 8. Workers dinâmicos: 5 e depois 2

O arquivo `compose/workers-dynamic.yaml` tem **um único serviço** de worker, sem `container_name` nem `hostname` fixos. A quantidade de réplicas é escolhida na hora, com `--scale`, sem editar o arquivo.

![Subida com 5 workers](img/05-scale-5-terminal.png)\
*Figura 13 — `--scale airflow-worker=5` cria 5 containers, que ficam `healthy` e respondem ao `inspect ping` (`5 nodes online`). Sem hostname fixo, cada worker usa o ID do container como nome.*

![Flower com 5 workers](img/05-flower-5-workers.png)\
*Figura 14 — Flower com 5 workers online. Os 3 fixos anteriores continuam no histórico como Offline.*

![Graph com 5 workers](img/05-airflow-graph.png)\
*Figura 15 — Execução `fase5-validacao` com os 5 workers: as três coletas começam às 21:10:37 (horário local) e todas terminam em `success` na primeira tentativa.*

Para reduzir para 2 **sem derrubar os serviços**, a DAG foi pausada e confirmou-se que nenhum worker tinha tasks ativas ou reservadas. Esse cuidado é necessário porque o `--scale` escolhe os containers a remover sem saber se estão ocupados. Os IDs e horários de início dos containers foram registrados antes e depois:

![Redução para 2 workers](img/05-scale-2-terminal.png)\
*Figura 16 — `worker-1` e `worker-2` ficam `Running`, e `worker-3`, `-4` e `-5` são `Removed`. Os 2 que restaram têm os mesmos IDs e o mesmo horário de início de antes, ou seja, não foram reiniciados. O control plane segue `healthy`, com 55 minutos no ar.*

![Flower com 2 workers](img/05-flower-2-workers.png)\
*Figura 17 — Flower com 2 workers online e os removidos como Offline.*

## 9. Escala automática

### 9.1 Abordagem escolhida

Foi implementado um **autoscaler próprio** (`src/calango/autoscaler`), executado como serviço no projeto `calango-autoscaler`. A cada 10 segundos ele mede a demanda, decide quantos workers são necessários e atua no Docker.

**Em que informação se baseia.** O autoscaler conta, no **banco de metadados do Airflow**, as task instances nos estados `queued` e `running`. O tamanho da fila no Redis não foi usado sozinho porque não é confiável: quando um worker reserva uma mensagem, ela sai da lista do Redis, mas a task continua ocupando capacidade. O banco de metadados enxerga as tasks esperando e as em execução, independentemente de onde estejam.

**Quantos workers são necessários:**

> workers desejados = ⌈(queued + running) / concorrência⌉, limitado ao intervalo [1, 5]

Cada worker executa 2 tasks ao mesmo tempo (`AIRFLOW__CELERY__WORKER_CONCURRENCY=2`). Com 15 tasks de coleta, o cálculo daria 8, então o teto de 5 workers definido pela diretoria prevalece.

**Quando aumenta.** Imediatamente: assim que os workers desejados passam dos atuais, o autoscaler cria as réplicas que faltam com `docker compose up -d --no-recreate --scale`, que não mexe nos workers existentes.

**Quando diminui.** Só depois de a demanda ficar abaixo da capacidade atual por **60 segundos contínuos** (cooldown), para não oscilar quando a carga vem em ondas. Remove **um worker por ciclo**. Se a demanda voltar durante o cooldown, a descida é cancelada.

| Parâmetro (`.env`) | Valor | Função |
|---|---|---|
| `CALANGO_AUTOSCALER_MIN_WORKERS` | 1 | Mínimo definido pela diretoria |
| `CALANGO_AUTOSCALER_MAX_WORKERS` | 5 | Máximo definido pela diretoria |
| `WORKER_CONCURRENCY` | 2 | Tasks simultâneas por worker |
| `CALANGO_AUTOSCALER_POLL_INTERVAL_SECONDS` | 10 | Intervalo entre ciclos |
| `CALANGO_AUTOSCALER_SCALE_DOWN_COOLDOWN_SECONDS` | 60 | Tempo de demanda baixa antes de reduzir |
| `CALANGO_AUTOSCALER_DRAIN_TIMEOUT_SECONDS` | 120 | Prazo máximo da drenagem de um worker |
| `CALANGO_AUTOSCALER_STOP_TIMEOUT_SECONDS` | 300 | Prazo do Docker para parar um worker já drenado |

### 9.2 Como a redução não perde trabalho

Remover um worker ocupado pode interromper a task em execução: sem *warm shutdown*, ela recebe SIGTERM e falha; com ele, o Docker ainda pode matar o processo quando o prazo de parada estoura. Por isso a descida nunca usa `--scale` menor nem `docker stop` direto. Ela segue uma **drenagem**:

1. **Escolher só um worker ocioso.** Pelo `inspect` do Celery, só são candidatos os workers sem tasks `active` nem `reserved`. Se nenhum estiver ocioso, o ciclo fica em `HOLD` e tenta de novo depois.
2. **Parar de receber trabalho.** O autoscaler envia `cancel_consumer` da fila `default` **somente para aquele nó**. Os demais continuam consumindo normalmente.
3. **Confirmar que está vazio.** Ele verifica que o nó não consome mais nenhuma fila e não tem tasks `scheduled`, `reserved` nem `active`.
4. **Só então remover.** Para e remove exatamente aquele container.
5. **Desistir com segurança.** Se o prazo de drenagem estourar, o autoscaler devolve o consumo da fila (`add_consumer`) e não remove nada.

Defesas adicionais nos workers:
- **`prefetch multiplier = 1`:** o worker não reserva mais mensagens do que consegue executar.
- **`stop_grace_period` de 5 minutos.**
- **`DUMB_INIT_SETSID=0`:** o SIGTERM chega ao processo do Celery, que faz *warm shutdown*, ou seja, termina o que estiver executando antes de sair.

### 9.3 Alternativas consideradas

| Alternativa | Por que não foi escolhida |
|---|---|
| `--autoscale` do Celery | Escala processos **dentro** de um worker, não o número de workers, e o custo de manter a máquina ligada continua |
| KEDA com o Helm chart oficial do Airflow | É a solução de produção mais próxima e usa a mesma métrica (`queued` + `running`), mas exige um cluster Kubernetes |
| Autoscaling gerenciado de nuvem pela fila (ECS, ASG etc.) | Depende de um provedor de nuvem e não roda no ambiente local da atividade |
| KubernetesExecutor | Um pod por task, sem workers fixos. Muda o executor, e o enunciado exige CeleryExecutor |
| Escala agendada por horário (20h–23h) | Simples, mas não acompanha a demanda real: falha em picos fora do horário e gasta à toa num dia fraco |

### 9.4 Evidências

**Repouso.** Ao subir, o autoscaler não encontra nenhum worker e cria o mínimo de 1 (`SCALE_UP`). A partir daí fica em `HOLD`, com o motivo `capacity matches demand`.

![Autoscaler em repouso](img/06-autoscaler-repouso.png)\
*Figura 18 — Primeiro ciclo: `workers_atuais 0` → `SCALE_UP` para 1. Nos ciclos seguintes, `queued 0`, `running 0`, 1 worker e `HOLD`.*

![Flower com 1 worker em repouso](img/06-autoscaler-repouso-flower.png)\
*Figura 19 — Flower com 1 worker online, criado pelo autoscaler.*

**Pico.** Com o autoscaler em repouso e 1 worker, 5 execuções da DAG foram disparadas ao mesmo tempo, com 20 s por coleta. São 15 tasks de coleta e 5 de `summarize`.

![Antes do pico](img/07-antes-pico-flower.png)\
*Figura 20 — Antes do pico: 1 worker online.*

![Disparo do pico](img/07-disparo-terminal.png)\
*Figura 21 — As 5 execuções `black-friday-d358e2ea0e8f-01` a `-05` disparadas às 01:39:53 (UTC) pela API REST do Airflow.*

![Autoscaler subindo](img/07-autoscaler-subindo.png)\
*Figura 22 — Logs do autoscaler durante o pico.*

Os ciclos da Figura 22:

| Horário (UTC) | queued | running | Workers atuais | Desejados | Decisão |
|---|---|---|---|---|---|
| 01:39:47 | 0 | 0 | 1 | 1 | HOLD |
| 01:39:57 | 13 | 2 | 1 | 5 | **SCALE_UP** |
| 01:40:07 | 5 | 10 | 5 | 5 | HOLD |
| 01:40:17 | 3 | 10 | 5 | 5 | HOLD |
| 01:40:27 | 0 | 5 | 5 | 3 | HOLD (cooldown) |
| 01:40:37 | 0 | 3 | 5 | 2 | HOLD (cooldown) |
| 01:40:48 | 0 | 0 | 5 | 1 | HOLD (cooldown) |

Em um único ciclo, a capacidade foi de 1 para 5 workers. Com 10 vagas (5 × 2), 10 tasks rodaram ao mesmo tempo, e as demais esperaram na fila.

![Flower no pico](img/07-flower-pico.png)\
*Figura 23 — No pico: 5 workers online, cada um com 2 tasks ativas (10 no total).*

![Grid no pico](img/07-airflow-grid-pico.png)\
*Figura 24 — As 5 execuções do lote em `Running` ao mesmo tempo, com `simulated_delay_seconds: 20`.*

![Resumo da simulação](img/07-resumo-script.png)\
*Figura 25 — Resultado: as 5 execuções em `success`, com **0 tasks com falha e 0 com retry**, em 55,1 s.*

![Graph de uma execução do pico](img/07-airflow-graph-sem-falhas.png)\
*Figura 26 — Execução `black-friday-d358e2ea0e8f-02`: as 4 tasks em `success`, todas na primeira tentativa. As coletas começaram em horários diferentes (21:40:04 e 21:40:25, horário local) porque parte delas esperou vaga na fila durante o pico.*

**Descida.** As tasks terminaram por volta de 01:40:48. A demanda estava abaixo da capacidade desde 01:40:27, e cerca de 60 s depois o autoscaler começou a reduzir, um worker por ciclo, sempre drenando antes de remover:

![Autoscaler descendo](img/07-autoscaler-descendo.png)\
*Figura 27 — Quatro ciclos de `SCALE_DOWN` com a mensagem `removed drained worker`, um container por vez, até voltar a `HOLD` com 1 worker às 01:42:36.*

| Horário da remoção (UTC) | Worker removido | Workers restantes |
|---|---|---|
| 01:41:35 | `celery@337a19bc00c1` | 4 |
| 01:41:52 | `celery@78c07a32271b` | 3 |
| 01:42:09 | `celery@be78a7a213ea` | 2 |
| 01:42:26 | `celery@e59a3569781b` | 1 |

![Flower depois do pico](img/07-flower-pos-pico.png)\
*Figura 28 — Depois do pico: 1 worker online (`celery@f99b8aefa40d`, o mesmo de antes do pico) e 0 tasks com falha no cluster.*

**Linha do tempo.** O gráfico abaixo foi gerado pelo `scripts/plot_timeline.py` a partir do CSV que o autoscaler grava a cada ciclo:

![Linha do tempo do autoscaler](img/07-autoscaler-timeline.png)\
*Figura 29 — Capacidade e demanda ao longo do tempo, a partir da última amostra de repouso.*

O gráfico mostra:
- **Pico:** a demanda chega a 15 tasks (`queued` + `running`) logo após o disparo.
- **Subida:** os workers vão de 1 para 5 no ciclo seguinte.
- **Fim das tasks:** a demanda cai a 0 em cerca de 1 minuto.
- **Cooldown:** a linha de workers desejados cai junto com a demanda, mas os workers atuais permanecem em 5 até o fim do cooldown, por volta de 2 minutos.
- **Descida:** depois disso, os workers descem um a um até 1, por volta de 3 minutos.
- **Estabilidade:** o resto do gráfico mostra o sistema estável em 1 worker até a geração do gráfico, cerca de 15 minutos depois do início.

**Comparação com capacidade fixa.** Como estimativa teórica, 15 tasks de 20 s levariam cerca de 8 rodadas (≈ 160 s) com 1 worker (2 vagas) e cerca de 4 rodadas (≈ 80 s) com os 2 workers fixos do cenário original (4 vagas). Com o autoscaler, o lote inteiro terminou em 55,1 s, e a capacidade extra só existiu durante o pico.

## 10. Observações da execução

- **Nome das tasks no Flower.** Todas aparecem como `execute_workload` (Figura 9). No Airflow 3, toda task chega ao Celery com esse nome genérico. O nome real (`extract_load_users` etc.) só aparece no Airflow.
- **Execução extra na Fase 4.** Ao reativar a DAG, o Airflow criou uma execução agendada, porque o agendamento é diário e, com `catchup=False`, ele dispara apenas o intervalo mais recente. Por isso o Flower da Figura 9 mostra 8 tasks: 4 da execução agendada (coletas de 2 a 3 s, sem atraso simulado) e 4 da `fase4-validacao-1` (coletas de cerca de 11 s).
- **Fusos horários.** Os logs do autoscaler e o Flower usam UTC. A interface do Airflow mostra o horário local do navegador (UTC−4). A DAG é ancorada em `America/Sao_Paulo`.
- **Nomes dos workers.** Os workers fixos têm hostname próprio (`worker-1` a `worker-3`). Os dinâmicos usam o ID do container, porque réplicas não podem ter hostname fixo.

## 11. Conclusão e limitações

O pipeline coleta as três entidades em paralelo, grava de forma idempotente e roda num Airflow distribuído com CeleryExecutor em três arranjos: 3 workers fixos, workers dinâmicos manuais (5 e depois 2) e escala automática. No pico simulado, o autoscaler subiu de 1 para 5 workers em um ciclo, executou as 5 execuções sem nenhuma falha ou retry e voltou a 1 worker depois do cooldown, drenando cada worker antes de removê-lo. A capacidade passou a acompanhar a demanda, como pedido pela diretoria.

Limitações e próximos passos:
- **Ponto único de falha.** O autoscaler é um processo só. Se ele parar, **nenhuma task é perdida**: os workers existentes continuam consumindo a fila e executando normalmente, e apenas o ajuste automático da capacidade fica suspenso até ele voltar.
- **Acesso ao Docker.** O autoscaler precisa do socket do Docker, o que é aceitável num ambiente local de confiança. Em produção, a mesma política seria implementada com KEDA no Kubernetes ou com o autoscaling gerenciado do provedor de nuvem, usando a mesma métrica.
- **Tempo de reação.** A decisão de escalar leva no máximo um ciclo (10 s), e um worker novo leva alguns segundos para ficar pronto. No pico simulado, a capacidade foi de 1 para 5 workers no primeiro ciclo após o disparo. Para picos de poucos segundos, o intervalo do ciclo pode ser reduzido no `.env` (`CALANGO_AUTOSCALER_POLL_INTERVAL_SECONDS`).
- **Segredos.** Os valores do `.env.example` são apenas para desenvolvimento local. Qualquer outro ambiente deve gerar novos com `scripts/generate_secrets.py`.