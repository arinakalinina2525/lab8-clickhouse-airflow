# Лабораторная работа 8: Потоковая обработка данных (Kafka + ClickHouse + Airflow)

## Датасет
SabbirSzl/dlam-ts-project-data-2026 на HuggingFace
Объём: 479 232 строки, 170 МБ, формат CSV

## Архитектура (3 слоя)

Kafka (3 партиции)
  -> ClickHouse Kafka-таблица (staging.operations_queue)
  -> Materialized View (staging.mv_operations_kafka)
  -> Сырой слой с TTL 30 дней (staging.operations_raw)
  -> Параметризованные VIEW (valid / errors)
  -> Очищенный слой (storage.operations_clean) + Карантин (staging.operations_errors)
  -> Витрина AggregatingMergeTree (data_marts.operations_daily_stats)

## Структура репозитория
- dags/        — 2 DAG (watcher + ETL) и callbacks
- generator/   — генератор потока с инжекцией ошибок (битый JSON + негативный target)
- ddl/         — DDL трёх слоёв (schema.sql)
- infra/       — docker-compose и конфиги ClickHouse
  - docker-compose-clickhouse-airflow-kafka-final.yaml (главный файл)
  - clickhouse/docker-compose-clickhouse.yaml
  - kafka/docker-compose-kafka.yaml
  - airflow/docker-compose-airflow.yaml
- docs/        — отчёт по лабораторной работе (8-1 отчет.docx)

## Как воспроизвести стенд

1. Поднять контейнеры:
   cd infra
   docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d

2. Создать таблицы:
   Подключиться к ClickHouse через DBeaver (localhost:8123, admin/admin)
   и выполнить ddl/schema.sql

3. Создать топик Kafka:
   docker exec -it kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server kafka:9092 \
     --create --topic operations_forecast_stream \
     --partitions 3 --replication-factor 1

4. Настроить Connections в Airflow (http://localhost:8080, Admin -> Connections):
   click_test   : ClickHouse, host=clickhouse-single-node, port=8123, admin/admin
   kafka_default: Apache Kafka, extra = {"bootstrap.servers": "kafka:9092"}

5. Запустить генератор:
   python3 generator/stream_generator.py <путь_к_train.csv> [кол-во_записей]
   
   Пример:
   python3 generator/stream_generator.py ./train.csv 1000
   
   (создаёт 1000 записей: ~880 валидных + ~120 ошибок, Ctrl+C для остановки)

6. Запустить DAG:
   В Airflow UI включить operations_forecast_kafka_watcher_dag
   (он в режиме @continuous следит за Kafka и сам триггерит ETL)

## Ключевые особенности реализации
- Deferrable-режим сенсора (использует airflow-triggerer для асинхронного ожидания)
- Параметризованные VIEW для валидации и карантина ошибок
- Skip-индексы (idx_series, idx_time) и проекция в storage
- AggregatingMergeTree + материализованное представление для витрины
- TTL 30 дней на сырой слой
- on_failure_callback с кастомным алертом в логах при падении таска

## Доказательства работы
Все скриншоты (18 рисунков: docker ps, Kafka topic, LAG=0, DBeaver tree,
баланс слоёв, error_reason, витрина, EXPLAIN skip index, DAG-и, XCom,
connections, датасет, замеры query_log, симуляция падения)
находятся внутри отчёта docs/8-1 отчет.docx
