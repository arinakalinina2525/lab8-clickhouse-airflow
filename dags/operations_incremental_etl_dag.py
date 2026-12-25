import logging
from datetime import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook

CLICKHOUSE_CONN_ID = "click_test"

def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error(f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' упал (run_id={context['run_id']}).")

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "on_failure_callback": on_failure_alert,  # ← ДОБАВЛЕНО
}

with DAG(
    dag_id="operations_forecast_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["final_project", "etl"],
) as dag:

    @task(task_id="load_valid_data")
    def load_valid_data() -> dict:
        hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
        max_raw_res = hook.get_first("SELECT max(record_inserted_at) FROM staging.operations_raw")
        if not max_raw_res or not max_raw_res[0]:
            return {"valid": 0}
        max_raw = max_raw_res[0]
        max_clean_res = hook.get_first("SELECT max(raw_record_inserted_at) FROM storage.operations_clean")
        max_clean = max_clean_res[0] if max_clean_res and max_clean_res[0] else datetime(1970, 1, 1)
        p1 = max_clean.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
        p2 = max_raw.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
        logging.info(f"Valid load period: {p1} -> {p2}")
        sql = f"""
        INSERT INTO storage.operations_clean
        SELECT
            series_id, toDateTime(timestamp_str, 'Europe/Moscow') AS event_time,
            toFloat64OrNull(hour_sin), toFloat64OrNull(hour_cos),
            toFloat64OrNull(dow_sin), toFloat64OrNull(dow_cos),
            toUInt8OrNull(is_weekend), toFloat64OrNull(trend),
            toFloat64OrNull(workload_intensity), toFloat64OrNull(demand_forecast),
            toFloat64OrNull(staffing_forecast), toFloat64OrNull(upstream_quality_forecast),
            toFloat64OrNull(promotion_intensity), toFloat64OrNull(shock_risk),
            toUInt8OrNull(maintenance_known), toFloat64OrNull(unit_reliability_forecast),
            toFloat64OrNull(queue_pressure_forecast), toFloat64OrNull(network_pressure_forecast),
            toFloat64OrNull(event_load_forecast), toFloat64OrNull(service_irregularity_risk_forecast),
            toFloat64OrNull(throughput_disruption_risk_forecast), toFloat64OrNull(nominal_capacity),
            toFloat64OrNull(zone_sin), toFloat64OrNull(zone_cos),
            toDecimal64OrNull(target_str, 2) AS target,
            record_inserted_at AS raw_record_inserted_at,
            now64(3, 'Europe/Moscow') AS record_inserted_at
        FROM staging.operations_raw
        WHERE record_inserted_at > toDateTime64('{p1}', 3, 'Europe/Moscow')
          AND record_inserted_at <= toDateTime64('{p2}', 3, 'Europe/Moscow')
          AND NOT (
                (_error IS NOT NULL AND _error != '')
             OR (series_id IS NULL OR series_id = '')
             OR (toDateTimeOrNull(timestamp_str, 'Europe/Moscow') IS NULL)
             OR (toDecimal64OrNull(target_str, 2) IS NULL OR toDecimal64OrNull(target_str, 2) < 0)
          )
        """
        rows_before = hook.get_first("SELECT count() FROM storage.operations_clean")[0]
        hook.run(sql)
        rows_after = hook.get_first("SELECT count() FROM storage.operations_clean")[0]
        return {"valid": rows_after - rows_before}

    @task(task_id="load_error_data")
    def load_error_data() -> dict:
        hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
        max_raw_res = hook.get_first("SELECT max(record_inserted_at) FROM staging.operations_raw")
        if not max_raw_res or not max_raw_res[0]:
            return {"errors": 0}
        max_raw = max_raw_res[0]
        max_err_res = hook.get_first("SELECT max(record_inserted_at) FROM staging.operations_errors")
        max_err = max_err_res[0] if max_err_res and max_err_res[0] else datetime(1970, 1, 1)
        p1 = max_err.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
        p2 = max_raw.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
        logging.info(f"Error load period: {p1} -> {p2}")
        sql = f"""
        INSERT INTO staging.operations_errors
        (series_id, timestamp_str, hour_sin, hour_cos, dow_sin, dow_cos, is_weekend, trend, workload_intensity, demand_forecast, staffing_forecast, upstream_quality_forecast, promotion_intensity, shock_risk, maintenance_known, unit_reliability_forecast, queue_pressure_forecast, network_pressure_forecast, event_load_forecast, service_irregularity_risk_forecast, throughput_disruption_risk_forecast, nominal_capacity, zone_sin, zone_cos, target_str, _message_timestamp, raw_record_inserted_at, record_inserted_at, _topic, _partition, _offset, _error, _raw_message, error_reason)
        SELECT
            series_id, timestamp_str, hour_sin, hour_cos, dow_sin, dow_cos, is_weekend, trend, workload_intensity, demand_forecast, staffing_forecast, upstream_quality_forecast, promotion_intensity, shock_risk, maintenance_known, unit_reliability_forecast, queue_pressure_forecast, network_pressure_forecast, event_load_forecast, service_irregularity_risk_forecast, throughput_disruption_risk_forecast, nominal_capacity, zone_sin, zone_cos, target_str, _message_timestamp, record_inserted_at AS raw_record_inserted_at, now64(3, 'Europe/Moscow') AS record_inserted_at, _topic, _partition, _offset, _error, _raw_message,
            multiIf(
                _error IS NOT NULL AND _error != '', 'kafka_json_parse_error',
                series_id IS NULL OR series_id = '', 'null_or_empty_series_id',
                toDateTimeOrNull(timestamp_str, 'Europe/Moscow') IS NULL, 'invalid_timestamp',
                toDecimal64OrNull(target_str, 2) IS NULL, 'invalid_target_unparseable',
                toDecimal64OrNull(target_str, 2) < 0, 'invalid_target_negative',
                'unknown_business_rule'
            ) AS error_reason
        FROM staging.operations_raw
        WHERE record_inserted_at > toDateTime64('{p1}', 3, 'Europe/Moscow')
          AND record_inserted_at <= toDateTime64('{p2}', 3, 'Europe/Moscow')
          AND (
                (_error IS NOT NULL AND _error != '')
             OR (series_id IS NULL OR series_id = '')
             OR (toDateTimeOrNull(timestamp_str, 'Europe/Moscow') IS NULL)
             OR (toDecimal64OrNull(target_str, 2) IS NULL OR toDecimal64OrNull(target_str, 2) < 0)
          )
        """
        rows_before = hook.get_first("SELECT count() FROM staging.operations_errors")[0]
        hook.run(sql)
        rows_after = hook.get_first("SELECT count() FROM staging.operations_errors")[0]
        return {"errors": rows_after - rows_before}

    @task(task_id="check_results")
    def check_results(valid_result: dict, error_result: dict) -> dict:
        v = valid_result.get("valid", 0) if valid_result else 0
        e = error_result.get("errors", 0) if error_result else 0
        summary = {"inserted_valid": v, "inserted_errors": e}
        logging.info(f"Итог: {summary}")
        return summary

    @task(task_id="notify")
    def do_notify(summary: dict):
        logging.info(f"Финальный отчет: {summary}")

    v = load_valid_data()
    e = load_error_data()
    s = check_results(v, e)
    do_notify(s)
