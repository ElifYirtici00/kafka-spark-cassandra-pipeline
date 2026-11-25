#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"
mode=${1:-all}
case "$mode" in all|hdfs|pipeline) ;; *) echo "Usage: bash scripts/verify-native.sh [all|hdfs|pipeline]" >&2; exit 2 ;; esac
umask 077
mkdir -p -- "$state"
temporary=$(mktemp -d "$state/smoke.XXXXXXXX")
read -r run_id </proc/sys/kernel/random/uuid
topic="expense-smoke-$run_id"
keyspace="expense_smoke_${run_id//-/}"
hdfs_dir="/expense-smoke-$run_id"
hdfs_created=0
topic_created=0
keyspace_created=0
record='{"record_id":307,"description":"milestone 2 smoke test","quantity":2,"payment":12.34}'

hdfs_cmd() {
  timeout 90s env "JAVA_HOME=$hadoop_java" "HADOOP_CONF_DIR=$hadoop_home/etc/hadoop" "$hadoop_home/bin/hdfs" "$@"
}

kafka_cli() {
  local command=$1
  shift
  timeout 35s env "JAVA_HOME=$java21" "LOG_DIR=$state/logs/kafka" "KAFKA_HEAP_OPTS=-Xmx256m" \
    "$kafka/bin/$command.sh" --bootstrap-server 127.0.0.1:9092 "$@"
}

cql() {
  timeout 35s env CQLSH_PYTHON=/usr/bin/python3 "$cassandra/bin/cqlsh" 127.0.0.1 9042 --execute "$1"
}

cleanup() {
  local result=$? attempt topics
  trap - EXIT
  if (( keyspace_created )); then
    cql "DROP KEYSPACE $keyspace" && printf 'Removed temporary Cassandra keyspace %s\n' "$keyspace" || result=1
  fi
  if (( topic_created )); then
    if kafka_cli kafka-topics --delete --topic "$topic"; then
      for ((attempt=0; attempt<10; attempt++)); do
        if topics=$(kafka_cli kafka-topics --list) && ! grep -Fxq "$topic" <<<"$topics"; then
          printf 'Removed temporary Kafka topic %s\n' "$topic"
          break
        fi
        sleep 1
      done
      if (( attempt == 10 )); then printf 'Topic deletion did not finish: %s\n' "$topic" >&2; result=1; fi
    else
      result=1
    fi
  fi
  if (( hdfs_created )); then
    hdfs_cmd dfs -rm -r -skipTrash "$hdfs_dir" && printf 'Removed temporary HDFS directory %s\n' "$hdfs_dir" || result=1
  fi
  rm -rf -- "$temporary"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

verify_hdfs() {
  local existing paths file attempt
  local -a samples
  [[ $(hdfs_cmd getconf -confKey fs.defaultFS) == hdfs://localhost:9000 ]] || {
    echo "HDFS is not configured for the expected local namespace." >&2
    return 1
  }
  for ((attempt=0; attempt<30; attempt++)); do
    if hdfs_cmd dfsadmin -report >"$temporary/hdfs-report" &&
       grep -q 'Live datanodes (1)' "$temporary/hdfs-report"; then
      echo "PASS: one live HDFS DataNode"
      break
    fi
    sleep 2
  done
  (( attempt < 30 )) || { echo "HDFS did not register one live DataNode." >&2; return 1; }
  hdfs_cmd dfs -ls -R / >"$temporary/hdfs-files"
  paths=$(python3 - "$temporary/hdfs-files" <<'PY'
from pathlib import Path
import sys

files = []
for line in Path(sys.argv[1]).read_text().splitlines():
    fields = line.split(maxsplit=7)
    if len(fields) == 8 and fields[0].startswith("-") and int(fields[4]) > 0 and not fields[7].startswith("/expense-smoke-"):
        files.append((int(fields[4]), fields[7]))
if not files:
    raise SystemExit("No existing nonempty HDFS file could be used for the read test")
for _, name in sorted(files)[:3]:
    print(name)
PY
  )
  mapfile -t samples <<<"$paths"
  for existing in "${samples[@]}"; do
    file="$temporary/existing"
    hdfs_cmd dfs -cat "$existing" >"$file"
    test -s "$file"
  done
  printf 'PASS: read %s existing HDFS files\n' "${#samples[@]}"
  hdfs_cmd dfsadmin -safemode wait
  hdfs_cmd dfs -mkdir "$hdfs_dir"
  hdfs_created=1
  printf '%s\n' "$record" >"$temporary/local"
  hdfs_cmd dfs -put "$temporary/local" "$hdfs_dir/record.json"
  hdfs_cmd dfs -cat "$hdfs_dir/record.json" >"$temporary/readback"
  cmp "$temporary/local" "$temporary/readback"
  echo "PASS: temporary HDFS write and exact read-back"
}

verify_pipeline() {
  local consumed
  curl -fsS --max-time 10 http://127.0.0.1:18080/json/ | python3 -c '
import json, sys
master = json.load(sys.stdin)
workers = [worker for worker in master["workers"] if worker["state"] == "ALIVE"]
if len(workers) != 1 or (workers[0]["cores"], workers[0]["memory"]) != (4, 2048):
    raise SystemExit("Expected one live Spark worker with four cores and 2048 MiB")
print("PASS: Spark master has one live worker with four cores and 2048 MiB")
'
  kafka_cli kafka-topics --create --topic "$topic" --partitions 1 --replication-factor 1
  topic_created=1
  printf '%s\n' "$record" | kafka_cli kafka-console-producer --topic "$topic" --command-property acks=all
  consumed=$(kafka_cli kafka-console-consumer --topic "$topic" --from-beginning --max-messages 1 --timeout-ms 15000)
  [[ "$consumed" == "$record" ]] || { echo "Kafka read-back differed from the input." >&2; return 1; }
  echo "PASS: temporary Kafka topic produce and consume"

  cql "CREATE KEYSPACE $keyspace WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
  keyspace_created=1
  cql "CREATE TABLE $keyspace.records (record_id int PRIMARY KEY, description text, quantity int, payment decimal)"
  cql "INSERT INTO $keyspace.records (record_id, description, quantity, payment) VALUES (1, 'cql probe', 1, 1.00)"
  cql "SELECT description FROM $keyspace.records WHERE record_id = 1" | grep -q 'cql probe'
  echo "PASS: dedicated Cassandra keyspace write and read"

  if ! timeout 600s env "JAVA_HOME=$java17" SPARK_LOCAL_IP=127.0.0.1 "SPARK_LOCAL_DIRS=$state/spark/local" \
    "$spark/bin/spark-submit" --properties-file "$repo/config/spark-defaults.conf.example" --driver-memory 768m \
    --conf "spark.jars.ivy=$state/spark/ivy" --conf "spark.jars.ivySettings=$repo/config/spark-ivysettings.xml" \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
    "$repo/scripts/spark-connector-smoke.py" "$topic" "$keyspace" >"$state/logs/spark-connector-smoke.log" 2>&1; then
    printf 'Spark smoke test failed. See %s/logs/spark-connector-smoke.log\n' "$state" >&2
    return 1
  fi
  cql "SELECT JSON record_id, description, quantity, payment FROM $keyspace.records WHERE record_id = 307" |
    python3 -c '
from decimal import Decimal
import json, sys

rows = [json.loads(line.strip(), parse_float=Decimal) for line in sys.stdin if line.lstrip().startswith("{")]
if len(rows) != 1:
    raise SystemExit("Expected one Cassandra row read back after the Spark write")
row = rows[0]
row["payment"] = Decimal(row["payment"])
expected = {"record_id": 307, "description": "milestone 2 smoke test", "quantity": 2, "payment": Decimal("12.34")}
if row != expected:
    raise SystemExit(f"Cassandra row differs from Kafka input: {row!r}")
print("PASS: Kafka -> standalone Spark -> Cassandra with both pinned connectors and exact CQL read-back")
'
}

if [[ "$mode" == all || "$mode" == hdfs ]]; then verify_hdfs; fi
if [[ "$mode" == all || "$mode" == pipeline ]]; then verify_pipeline; fi
