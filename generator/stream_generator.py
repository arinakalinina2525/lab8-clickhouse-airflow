#!/usr/bin/env python3
import csv, json, subprocess, time, sys, os

# Путь к CSV: аргумент командной строки или файл рядом со скриптом
if len(sys.argv) > 1:
    CSV_PATH = sys.argv[1]
else:
    CSV_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "train.csv")

MAX_RECORDS = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
TOPIC = "operations_forecast_stream"

if not os.path.exists(CSV_PATH):
    print(f"Ошибка: файл {CSV_PATH} не найден.")
    print("Использование: python3 stream_generator.py <путь_к_train.csv> [кол-во_записей]")
    sys.exit(1)

cmd = [
    "docker", "exec", "-i", "kafka-kraft-single",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", TOPIC,
    "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]
proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)
print(f"Генератор запущен. CSV: {CSV_PATH}, максимум записей: {MAX_RECORDS}")
print("Ctrl+C для остановки.")

i = 1
try:
    with open(CSV_PATH, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            if i > MAX_RECORDS:
                print(f"Достигнут лимит {MAX_RECORDS} записей. Остановка.")
                break
            payload = dict(row)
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
