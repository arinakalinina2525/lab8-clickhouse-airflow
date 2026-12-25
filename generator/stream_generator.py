#!/usr/bin/env python3
import csv, json, subprocess, time

CSV_PATH = "/home/arina/train.csv"
TOPIC = "operations_forecast_stream"

cmd = [
    "docker", "exec", "-i", "kafka-kraft-single",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", TOPIC,
    "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]
proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)
print("Генератор запущен. Ctrl+C для остановки.")

i = 1
try:
    with open(CSV_PATH, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            payload = dict(row)
            # Переименовываем поля под имена в таблице ClickHouse
            payload['timestamp_str'] = payload.pop('timestamp', None)
            payload['target_str'] = payload.pop('target', None)
            if payload['target_str'] is not None:
                payload['target_str'] = str(payload['target_str'])

            is_bad_json = (i % 25 == 0)
            is_bad_biz = (i % 10 == 0)
            if is_bad_json:
                line = '{"broken_json_syntax": true, "id": ' + str(i)
            else:
                if is_bad_biz:
                    payload['target_str'] = "-999.00"
                line = json.dumps(payload)
            proc.stdin.write(line + "\n")
            proc.stdin.flush()
            if i % 100 == 0:
                tag = "BAD_JSON" if is_bad_json else ("BAD_BIZ" if is_bad_biz else "VALID")
                print(f"[#{i}] [{tag}]")
            i += 1
            time.sleep(0.02)
except KeyboardInterrupt:
    print("\nОстановка...")
    proc.stdin.close()
    proc.wait()
