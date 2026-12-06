import logging
import socket
import time
from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

from calango.extract import Entity
from calango.storage import extract_and_load

logger = logging.getLogger(__name__)


@dag(
    dag_id="marketplace_ingestion",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    schedule="0 0 * * *",
    catchup=False,
    max_active_runs=10,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    params={"simulated_delay_seconds": Param(0, type="integer", minimum=0)},
    tags=["marketplace", "ingestion"],
    doc_md=(
        "Coleta usuários, produtos e carrinhos da FakeStore API em paralelo e grava no Postgres. "
        "A task final registra as contagens recebidas via XCom."
    ),
)
def marketplace_ingestion():
    @task(multiple_outputs=False)
    def ingest(entity: str) -> dict:
        logger.info("entity=%s worker=%s", entity, socket.gethostname())
        time.sleep(get_current_context()["params"]["simulated_delay_seconds"])
        return extract_and_load(Entity(entity))

    @task
    def summarize(users: dict, products: dict, carts: dict) -> None:
        for summary in (users, products, carts):
            logger.info("entity=%s records=%d", summary["entity"], summary["records"])

    summarize(
        ingest.override(task_id="extract_load_users")(Entity.USERS.value),
        ingest.override(task_id="extract_load_products")(Entity.PRODUCTS.value),
        ingest.override(task_id="extract_load_carts")(Entity.CARTS.value),
    )


marketplace_ingestion_dag = marketplace_ingestion()
