CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

-- ---------- STAGING: очередь Kafka ----------
DROP TABLE IF EXISTS staging.operations_queue;
CREATE TABLE staging.operations_queue
(
    series_id Nullable(String), timestamp_str Nullable(String),
    hour_sin Nullable(String), hour_cos Nullable(String),
    dow_sin Nullable(String), dow_cos Nullable(String),
    is_weekend Nullable(String), trend Nullable(String),
    workload_intensity Nullable(String), demand_forecast Nullable(String),
    staffing_forecast Nullable(String), upstream_quality_forecast Nullable(String),
    promotion_intensity Nullable(String), shock_risk Nullable(String),
    maintenance_known Nullable(String), unit_reliability_forecast Nullable(String),
    queue_pressure_forecast Nullable(String), network_pressure_forecast Nullable(String),
    event_load_forecast Nullable(String), service_irregularity_risk_forecast Nullable(String),
    throughput_disruption_risk_forecast Nullable(String), nominal_capacity Nullable(String),
    zone_sin Nullable(String), zone_cos Nullable(String),
    target_str Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'operations_forecast_stream',
    kafka_group_name = 'clickhouse_operations_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 5000,
    kafka_max_block_size = 10000;

-- ---------- STAGING: сырой слой с TTL ----------
DROP TABLE IF EXISTS staging.operations_raw;
CREATE TABLE staging.operations_raw
(
    series_id Nullable(String), timestamp_str Nullable(String),
    hour_sin Nullable(String), hour_cos Nullable(String),
    dow_sin Nullable(String), dow_cos Nullable(String),
    is_weekend Nullable(String), trend Nullable(String),
    workload_intensity Nullable(String), demand_forecast Nullable(String),
    staffing_forecast Nullable(String), upstream_quality_forecast Nullable(String),
    promotion_intensity Nullable(String), shock_risk Nullable(String),
    maintenance_known Nullable(String), unit_reliability_forecast Nullable(String),
    queue_pressure_forecast Nullable(String), network_pressure_forecast Nullable(String),
    event_load_forecast Nullable(String), service_irregularity_risk_forecast Nullable(String),
    throughput_disruption_risk_forecast Nullable(String), nominal_capacity Nullable(String),
    zone_sin Nullable(String), zone_cos Nullable(String),
    target_str Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

-- ---------- STAGING: MV из Kafka в raw ----------
DROP VIEW IF EXISTS staging.mv_operations_kafka;
CREATE MATERIALIZED VIEW staging.mv_operations_kafka TO staging.operations_raw AS
SELECT
    series_id, timestamp_str, hour_sin, hour_cos, dow_sin, dow_cos,
    is_weekend, trend, workload_intensity, demand_forecast, staffing_forecast,
    upstream_quality_forecast, promotion_intensity, shock_risk, maintenance_known,
    unit_reliability_forecast, queue_pressure_forecast, network_pressure_forecast,
    event_load_forecast, service_irregularity_risk_forecast, throughput_disruption_risk_forecast,
    nominal_capacity, zone_sin, zone_cos, target_str,
    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic, _partition, _offset, _error, _raw_message
FROM staging.operations_queue;

-- ---------- STAGING: карантин ошибок ----------
DROP TABLE IF EXISTS staging.operations_errors;
CREATE TABLE staging.operations_errors
(
    series_id Nullable(String), timestamp_str Nullable(String),
    hour_sin Nullable(String), hour_cos Nullable(String),
    dow_sin Nullable(String), dow_cos Nullable(String),
    is_weekend Nullable(String), trend Nullable(String),
    workload_intensity Nullable(String), demand_forecast Nullable(String),
    staffing_forecast Nullable(String), upstream_quality_forecast Nullable(String),
    promotion_intensity Nullable(String), shock_risk Nullable(String),
    maintenance_known Nullable(String), unit_reliability_forecast Nullable(String),
    queue_pressure_forecast Nullable(String), network_pressure_forecast Nullable(String),
    event_load_forecast Nullable(String), service_irregularity_risk_forecast Nullable(String),
    throughput_disruption_risk_forecast Nullable(String), nominal_capacity Nullable(String),
    zone_sin Nullable(String), zone_cos Nullable(String),
    target_str Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    error_reason LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, error_reason);

-- ---------- STAGING: параметризованное VIEW валидных ----------
DROP VIEW IF EXISTS staging.operations_valid_view;
CREATE VIEW staging.operations_valid_view AS
WITH
  {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
  {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end
SELECT
    series_id,
    toDateTime(timestamp_str, 'Europe/Moscow') AS event_time,
    toFloat64OrNull(hour_sin) AS hour_sin,
    toFloat64OrNull(hour_cos) AS hour_cos,
    toFloat64OrNull(dow_sin) AS dow_sin,
    toFloat64OrNull(dow_cos) AS dow_cos,
    toUInt8OrNull(is_weekend) AS is_weekend,
    toFloat64OrNull(trend) AS trend,
    toFloat64OrNull(workload_intensity) AS workload_intensity,
    toFloat64OrNull(demand_forecast) AS demand_forecast,
    toFloat64OrNull(staffing_forecast) AS staffing_forecast,
    toFloat64OrNull(upstream_quality_forecast) AS upstream_quality_forecast,
    toFloat64OrNull(promotion_intensity) AS promotion_intensity,
    toFloat64OrNull(shock_risk) AS shock_risk,
    toUInt8OrNull(maintenance_known) AS maintenance_known,
    toFloat64OrNull(unit_reliability_forecast) AS unit_reliability_forecast,
    toFloat64OrNull(queue_pressure_forecast) AS queue_pressure_forecast,
    toFloat64OrNull(network_pressure_forecast) AS network_pressure_forecast,
    toFloat64OrNull(event_load_forecast) AS event_load_forecast,
    toFloat64OrNull(service_irregularity_risk_forecast) AS service_irregularity_risk_forecast,
    toFloat64OrNull(throughput_disruption_risk_forecast) AS throughput_disruption_risk_forecast,
    toFloat64OrNull(nominal_capacity) AS nominal_capacity,
    toFloat64OrNull(zone_sin) AS zone_sin,
    toFloat64OrNull(zone_cos) AS zone_cos,
    toDecimal64OrNull(target_str, 2) AS target,
    record_inserted_at AS raw_record_inserted_at
FROM staging.operations_raw
WHERE record_inserted_at > inserted_start AND record_inserted_at <= inserted_end
  AND NOT (
        (_error IS NOT NULL AND _error != '')
     OR (series_id IS NULL OR series_id = '')
     OR (toDateTimeOrNull(timestamp_str, 'Europe/Moscow') IS NULL)
     OR (toDecimal64OrNull(target_str, 2) IS NULL OR toDecimal64OrNull(target_str, 2) < 0)
  );

-- ---------- STAGING: параметризованное VIEW ошибок ----------
DROP VIEW IF EXISTS staging.operations_errors_view;
CREATE VIEW staging.operations_errors_view AS
WITH
  {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
  {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end
SELECT
    series_id, timestamp_str, hour_sin, hour_cos, dow_sin, dow_cos,
    is_weekend, trend, workload_intensity, demand_forecast, staffing_forecast,
    upstream_quality_forecast, promotion_intensity, shock_risk, maintenance_known,
    unit_reliability_forecast, queue_pressure_forecast, network_pressure_forecast,
    event_load_forecast, service_irregularity_risk_forecast, throughput_disruption_risk_forecast,
    nominal_capacity, zone_sin, zone_cos, target_str,
    _message_timestamp,
    record_inserted_at AS raw_record_inserted_at,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic, _partition, _offset, _error, _raw_message,
    multiIf(
        _error IS NOT NULL AND _error != '', 'kafka_json_parse_error',
        series_id IS NULL OR series_id = '', 'null_or_empty_series_id',
        toDateTimeOrNull(timestamp_str, 'Europe/Moscow') IS NULL, 'invalid_timestamp',
        toDecimal64OrNull(target_str, 2) IS NULL, 'invalid_target_unparseable',
        toDecimal64OrNull(target_str, 2) < 0, 'invalid_target_negative',
        'unknown_business_rule'
    ) AS error_reason
FROM staging.operations_raw
WHERE record_inserted_at > inserted_start AND record_inserted_at <= inserted_end
  AND (
        (_error IS NOT NULL AND _error != '')
     OR (series_id IS NULL OR series_id = '')
     OR (toDateTimeOrNull(timestamp_str, 'Europe/Moscow') IS NULL)
     OR (toDecimal64OrNull(target_str, 2) IS NULL OR toDecimal64OrNull(target_str, 2) < 0)
  );

-- ---------- STORAGE: очищенная таблица фактов ----------
DROP TABLE IF EXISTS storage.operations_clean;
CREATE TABLE storage.operations_clean
(
    series_id LowCardinality(String),
    event_time DateTime('Europe/Moscow'),
    hour_sin Float64, hour_cos Float64,
    dow_sin Float64, dow_cos Float64,
    is_weekend UInt8, trend Float64,
    workload_intensity Float64, demand_forecast Float64,
    staffing_forecast Float64, upstream_quality_forecast Float64,
    promotion_intensity Float64, shock_risk Float64,
    maintenance_known UInt8, unit_reliability_forecast Float64,
    queue_pressure_forecast Float64, network_pressure_forecast Float64,
    event_load_forecast Float64, service_irregularity_risk_forecast Float64,
    throughput_disruption_risk_forecast Float64, nominal_capacity Float64,
    zone_sin Float64, zone_cos Float64,
    target Decimal(10, 2),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_series series_id TYPE set(100) GRANULARITY 1,
    INDEX idx_time event_time TYPE minmax GRANULARITY 1,
    INDEX idx_raw_ts raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (series_id, event_time);

-- проекция для дневных агрегаций
ALTER TABLE storage.operations_clean
ADD PROJECTION IF NOT EXISTS proj_daily_stats (
    SELECT toDate(event_time) AS event_date, series_id,
           count() AS cnt, avg(target) AS avg_target, sum(target) AS sum_target
    GROUP BY event_date, series_id
);

-- ---------- DATA MARTS: витрина ----------
DROP VIEW IF EXISTS data_marts.mv_operations_daily_stats;
DROP TABLE IF EXISTS data_marts.operations_daily_stats;
DROP VIEW IF EXISTS data_marts.v_operations_daily_stats;

CREATE TABLE data_marts.operations_daily_stats
(
    event_date Date,
    series_id LowCardinality(String),
    events_cnt AggregateFunction(count),
    target_sum AggregateFunction(sum, Float64),
    target_avg AggregateFunction(avg, Float64),
    target_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (series_id, event_date);

CREATE MATERIALIZED VIEW data_marts.mv_operations_daily_stats
TO data_marts.operations_daily_stats
(
    event_date Date, series_id LowCardinality(String),
    events_cnt AggregateFunction(count),
    target_sum AggregateFunction(sum, Float64),
    target_avg AggregateFunction(avg, Float64),
    target_p95 AggregateFunction(quantileTDigest(0.95), Float64)
)
AS
SELECT
    toDate(event_time) AS event_date, series_id,
    countState() AS events_cnt,
    sumState(toFloat64(target)) AS target_sum,
    avgState(toFloat64(target)) AS target_avg,
    quantileTDigestState(0.95)(toFloat64(target)) AS target_p95
FROM storage.operations_clean
GROUP BY event_date, series_id;

CREATE VIEW data_marts.v_operations_daily_stats AS
SELECT
    event_date, series_id,
    countMerge(events_cnt) AS events_cnt,
    round(sumMerge(target_sum), 2) AS target_sum,
    round(avgMerge(target_avg), 2) AS target_avg,
    round(quantileTDigestMerge(0.95)(target_p95), 2) AS target_p95
FROM data_marts.operations_daily_stats
GROUP BY event_date, series_id
ORDER BY event_date DESC, series_id;
