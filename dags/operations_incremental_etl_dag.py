import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook

CLICKHOUSE_CONN_ID = "click_test"

def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' упал "
        f"(run_id={context['run_id']})."
    )

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_alert,
}

with DAG(
    dag_id="operations_forecast_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    sla=timedelta(hours=1),
    tags=["final_project", "etl"],
) as dag:

    @task_group(group_id="load_group")
    def load_group():
        @task(task_id="get_max_raw_inserted_at")
        def get_max_raw_inserted_at() -> str:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            res = hook.get_first(
                "SELECT max(record_inserted_at) FROM staging.operations_raw"
            )
            if not res or not res[0]:
                return None
            return res[0].strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

        @task(task_id="get_max_clean_inserted_at")
        def get_max_clean_inserted_at() -> str:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            res = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM storage.operations_clean"
            )
            if not res or not res[0]:
                return "1970-01-01 00:00:00.000"
            return res[0].strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

        @task(task_id="get_max_error_inserted_at")
        def get_max_error_inserted_at() -> str:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            res = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM staging.operations_errors"
            )
            if not res or not res[0]:
                return "1970-01-01 00:00:00.000"
            return res[0].strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

        @task(task_id="load_valid_data")
        def load_valid_data(p1: str, p2: str) -> dict:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            if not p2:
                return {"valid": 0}
            logging.info(f"Valid load period: {p1} -> {p2}")
            sql = f"""
            INSERT INTO storage.operations_clean
            SELECT * FROM staging.operations_valid_view('{p1}', '{p2}')
            """
            rows_before = hook.get_first(
                "SELECT count() FROM storage.operations_clean"
            )[0]
            hook.run(sql)
            rows_after = hook.get_first(
                "SELECT count() FROM storage.operations_clean"
            )[0]
            return {"valid": rows_after - rows_before}

        @task(task_id="load_error_data")
        def load_error_data(p1: str, p2: str) -> dict:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            if not p2:
                return {"errors": 0}
            logging.info(f"Error load period: {p1} -> {p2}")
            sql = f"""
            INSERT INTO staging.operations_errors
            (series_id, timestamp_str, hour_sin, hour_cos, dow_sin, dow_cos,
             is_weekend, trend, workload_intensity, demand_forecast,
             staffing_forecast, upstream_quality_forecast, promotion_intensity,
             shock_risk, maintenance_known, unit_reliability_forecast,
             queue_pressure_forecast, network_pressure_forecast,
             event_load_forecast, service_irregularity_risk_forecast,
             throughput_disruption_risk_forecast, nominal_capacity,
             zone_sin, zone_cos, target_str, _message_timestamp,
             raw_record_inserted_at, record_inserted_at,
             _topic, _partition, _offset, _error, _raw_message, error_reason)
            SELECT * FROM staging.operations_errors_view('{p1}', '{p2}')
            """
            rows_before = hook.get_first(
                "SELECT count() FROM staging.operations_errors"
            )[0]
            hook.run(sql)
            rows_after = hook.get_first(
                "SELECT count() FROM staging.operations_errors"
            )[0]
            return {"errors": rows_after - rows_before}

        max_raw = get_max_raw_inserted_at()
        max_clean = get_max_clean_inserted_at()
        max_error = get_max_error_inserted_at()

        valid = load_valid_data(max_clean, max_raw)
        errors = load_error_data(max_error, max_raw)
        return {"valid": valid, "errors": errors}

    @task(task_id="check_results")
    def check_results(load_result: dict) -> dict:
        hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
        raw_count = hook.get_first(
            "SELECT count() FROM staging.operations_raw"
        )[0]
        clean_count = hook.get_first(
            "SELECT count() FROM storage.operations_clean"
        )[0]
        error_count = hook.get_first(
            "SELECT count() FROM staging.operations_errors"
        )[0]
        expected = clean_count + error_count
        if expected != raw_count:
            raise ValueError(
                f"Баланс не сошёлся: raw={raw_count}, "
                f"clean+errors={expected}"
            )
        v = load_result.get("valid", {}).get("valid", 0)
        e = load_result.get("errors", {}).get("errors", 0)
        summary = {
            "inserted_valid": v,
            "inserted_errors": e,
            "balance_ok": True,
        }
        logging.info(f"Итог: {summary}. Баланс: {raw_count} = {clean_count} + {error_count}")
        return summary

    @task(task_id="notify")
    def do_notify(summary: dict):
        logging.info(f"Финальный отчёт: {summary}")

    load_result = load_group()
    summary = check_results(load_result)
    do_notify(summary)
