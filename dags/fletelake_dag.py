"""DAG diario: generar -> Silver -> Gold -> chequeo de calidad."""

from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

HOME = os.getenv("FLETELAKE_HOME", "/opt/fletelake")
RUN = f"cd {HOME} && python -m"

with DAG(
    dag_id="fletelake_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    tags=["fletelake"],
    doc_md=__doc__,
) as dag:
    generar = BashOperator(
        task_id="generar_bronze",
        bash_command=f"{RUN} generator.generate_data --scale 0.2 --out $DATA_ROOT/bronze",
    )
    silver = BashOperator(task_id="bronze_a_silver", bash_command=f"{RUN} jobs.bronze_to_silver")
    gold = BashOperator(task_id="silver_a_gold", bash_command=f"{RUN} jobs.silver_to_gold")
    calidad = BashOperator(task_id="chequeo_calidad", bash_command=f"{RUN} jobs.check_quality")

    generar >> silver >> gold >> calidad
