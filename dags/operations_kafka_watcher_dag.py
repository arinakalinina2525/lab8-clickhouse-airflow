from datetime import datetime
from airflow import DAG
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "operations_forecast_stream"

default_args = {"owner": "airflow", "start_date": datetime(2026, 10, 1), "retries": 1}

with DAG(
    dag_id="operations_forecast_kafka_watcher_dag",
    default_args=default_args,
    schedule_interval="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["final_project", "kafka", "deferrable"],
) as dag:
    wait_for_kafka = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="operations_callbacks.check_kafka_message",
        deferrable=True,  # ← ИСПРАВЛЕНО
        poke_interval=10,
        timeout=300,
    )
    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="operations_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=50, max_batch_size=50, poll_timeout=10,
    )
    trigger_etl = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="operations_forecast_incremental_etl_dag",
        wait_for_completion=True, poke_interval=10,
        deferrable=True,
    )
    wait_for_kafka >> consume_microbatch >> trigger_etl
