#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"

usage() {
  echo "Usage: bash scripts/native-services.sh {start|stop|status} [all|hdfs|kafka|cassandra|spark]" >&2
  exit 2
}

case ${1:-} in start|stop|status) action=$1 ;; *) usage ;; esac
case ${2:-all} in
  all) services=(namenode datanode kafka cassandra spark-master spark-worker) ;;
  hdfs) services=(namenode datanode) ;;
  kafka|cassandra) services=("$2") ;;
  spark) services=(spark-master spark-worker) ;;
  *) usage ;;
esac
[[ $# -le 2 ]] || usage
umask 077
mkdir -p -- "$state"/{pids,logs}
exec 9>"$state/services.lock"
flock 9

listener() {
  local hex_port
  printf -v hex_port '%04X' "$1"
  awk -v suffix=":$hex_port" '$2 ~ (suffix "$") && $4 == "0A" { found=1 }
    END { exit !found }' /proc/net/tcp /proc/net/tcp6
}

managed_pid() {
  local name=$1 pid
  [[ -f "$state/pids/$name.pid" ]] || return 1
  read -r pid <"$state/pids/$name.pid" || return 1
  [[ "$pid" =~ ^[1-9][0-9]*$ && -r "/proc/$pid/environ" ]] || return 1
  grep -zFxq -- "EXPENSE_PIPELINE_SERVICE=$state/$name" "/proc/$pid/environ" 2>/dev/null || return 1
  printf '%s\n' "$pid"
}

ports() {
  case "$1" in
    namenode) echo '9000 9870' ;;
    datanode) echo '9866 9867 9864' ;;
    kafka) echo '9092 9093' ;;
    cassandra) echo '9042 7000 7199' ;;
    spark-master) echo '7077 18080' ;;
    spark-worker) echo '7078 18081' ;;
  esac
}

start_service() {
  local name=$1 port pid cluster_id
  local -a command expected_ports
  if pid=$(managed_pid "$name"); then
    printf '%s already managed (PID %s)\n' "$name" "$pid"
    return
  fi
  read -ra expected_ports <<<"$(ports "$name")"
  for port in "${expected_ports[@]}"; do
    if listener "$port"; then
      printf '%s: port %s already has a listener. Leaving it alone.\n' "$name" "$port" >&2
      return 1
    fi
  done

  case "$name" in
    namenode|datanode)
      mkdir -p "$state/logs/hdfs"
      command=(env "JAVA_HOME=$hadoop_java" "HADOOP_CONF_DIR=$hadoop_home/etc/hadoop"
        "HADOOP_LOG_DIR=$state/logs/hdfs" HADOOP_HEAPSIZE_MAX=384 "$hadoop_home/bin/hdfs" "$name")
      ;;
    kafka)
      mkdir -p "$state/kafka/data" "$state/logs/kafka"
      {
        cat "$repo/config/kafka.properties.example"
        printf '\nlog.dirs=%s\n' "$state/kafka/data"
      } >"$state/kafka/server.properties"
      if [[ ! -f "$state/kafka/data/meta.properties" ]]; then
        if [[ -n $(find "$state/kafka/data" -mindepth 1 -print -quit) ]]; then
          echo "Kafka data exists without metadata. Inspect it before initializing." >&2
          return 1
        fi
        cluster_id=$(env "JAVA_HOME=$java21" "LOG_DIR=$state/logs/kafka" "$kafka/bin/kafka-storage.sh" random-uuid)
        env "JAVA_HOME=$java21" "LOG_DIR=$state/logs/kafka" "$kafka/bin/kafka-storage.sh" format \
          --standalone --cluster-id "$cluster_id" --config "$state/kafka/server.properties"
      fi
      command=(env "JAVA_HOME=$java21" "LOG_DIR=$state/logs/kafka" "KAFKA_HEAP_OPTS=-Xms768m -Xmx768m"
        "$kafka/bin/kafka-server-start.sh" "$state/kafka/server.properties")
      ;;
    cassandra)
      mkdir -p "$state/cassandra/data" "$state/logs/cassandra"
      {
        cat "$repo/config/cassandra.yaml.example"
        python3 - "$state/cassandra/data" <<'PY'
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
print("data_file_directories:")
print(f"  - {json.dumps(str(root / 'data'))}")
for name, folder in {
    "commitlog_directory": "commitlog",
    "hints_directory": "hints",
    "saved_caches_directory": "saved_caches",
    "cdc_raw_directory": "cdc_raw",
}.items():
    print(f"{name}: {json.dumps(str(root / folder))}")
PY
      } >"$state/cassandra/cassandra.yaml"
      command=(env "JAVA_HOME=$java17" "CASSANDRA_LOG_DIR=$state/logs/cassandra" MAX_HEAP_SIZE=1536M
        JMX_PORT=7199 LOCAL_JMX=yes
        "JVM_EXTRA_OPTS=-Dcassandra.config=file:$state/cassandra/cassandra.yaml -XX:ActiveProcessorCount=4"
        "$cassandra/bin/cassandra" -f)
      ;;
    spark-master|spark-worker)
      mkdir -p "$state/spark"/{conf,work,local} "$state/logs/spark"
      cp "$repo/config/spark-defaults.conf.example" "$state/spark/conf/spark-defaults.conf"
      command=(env "JAVA_HOME=$java17" "SPARK_CONF_DIR=$state/spark/conf" SPARK_LOCAL_IP=127.0.0.1
        SPARK_DAEMON_MEMORY=384m "SPARK_LOCAL_DIRS=$state/spark/local" "SPARK_LOG_DIR=$state/logs/spark"
        "$spark/bin/spark-class")
      if [[ "$name" == spark-master ]]; then
        command+=(org.apache.spark.deploy.master.Master --host 127.0.0.1 --port 7077 --webui-port 18080)
      else
        command+=(org.apache.spark.deploy.worker.Worker --host 127.0.0.1 --port 7078 --webui-port 18081
          --work-dir "$state/spark/work" --cores 4 --memory 2g spark://127.0.0.1:7077)
      fi
      ;;
  esac

  nohup setsid env "EXPENSE_PIPELINE_SERVICE=$state/$name" "${command[@]}" </dev/null >>"$state/logs/$name.console.log" 2>&1 9>&- &
  pid=$!
  printf '%s\n' "$pid" >"$state/pids/$name.pid"
  for ((attempt=0; attempt<90; attempt++)); do
    kill -0 "$pid" 2>/dev/null || break
    if listener "${expected_ports[0]}" && managed_pid "$name" >/dev/null; then
      printf '%s listening on %s (PID %s)\n' "$name" "${expected_ports[0]}" "$pid"
      return
    fi
    sleep 1
  done
  printf '%s failed to become ready. See %s/logs/%s.console.log\n' "$name" "$state" "$name" >&2
  return 1
}

stop_service() {
  local name=$1 pid
  if ! pid=$(managed_pid "$name"); then
    printf '%s has no managed process\n' "$name"
    return
  fi
  kill -TERM "$pid"
  for ((attempt=0; attempt<60; attempt++)); do
    if ! managed_pid "$name" >/dev/null; then
      rm -f -- "$state/pids/$name.pid"
      printf '%s stopped\n' "$name"
      return
    fi
    sleep 1
  done
  printf '%s is still running after SIGTERM\n' "$name" >&2
  return 1
}

show_status() {
  local name=$1 pid port
  local -a expected_ports
  if pid=$(managed_pid "$name"); then
    printf '%s managed (PID %s)' "$name" "$pid"
  else
    printf '%s unmanaged or stopped' "$name"
  fi
  read -ra expected_ports <<<"$(ports "$name")"
  for port in "${expected_ports[@]}"; do
    if listener "$port"; then printf ' %s:listening' "$port"; else printf ' %s:closed' "$port"; fi
  done
  printf '\n'
}

case "$action" in
  start) for service in "${services[@]}"; do start_service "$service"; done ;;
  stop)
    result=0
    for ((index=${#services[@]}-1; index>=0; index--)); do stop_service "${services[index]}" || result=1; done
    exit "$result"
    ;;
  status) for service in "${services[@]}"; do show_status "$service"; done ;;
esac
