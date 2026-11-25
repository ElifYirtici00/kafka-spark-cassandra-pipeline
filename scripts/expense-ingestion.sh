#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"
if [[ $# != 1 || ! "$1" =~ ^(start|stop|status)$ ]]; then
  echo "Usage: bash scripts/expense-ingestion.sh {start|stop|status}" >&2
  exit 2
fi

umask 077
runtime="$state/ingestion"
log="$runtime/console.log"
mkdir -p -- "$runtime"
exec 9>"$runtime/control.lock"
flock 9

managed_pid() {
  local pid
  [[ -r "$runtime/driver.pid" ]] || return 1
  read -r pid <"$runtime/driver.pid" || return 1
  [[ "$pid" =~ ^[1-9][0-9]*$ && -r "/proc/$pid/environ" ]] || return 1
  grep -zFxq -- "EXPENSE_INGESTION_DRIVER=$runtime" "/proc/$pid/environ" 2>/dev/null || return 1
  printf '%s\n' "$pid"
}

case "$1" in
  start)
    if pid=$(managed_pid); then
      printf 'Ingestion already running (PID %s).\n' "$pid"
      exit 0
    fi
    timeout 35s env CQLSH_PYTHON=/usr/bin/python3 "$cassandra/bin/cqlsh" 127.0.0.1 9042 \
      --file "$repo/config/expense-ingestion.cql"
    rm -f -- "$runtime/stop.request" "$runtime/ready"
    nohup setsid env "EXPENSE_INGESTION_DRIVER=$runtime" bash "$repo/scripts/spark-submit-native.sh" \
      "$repo/spark/expense_ingestion.py" --checkpoint "$runtime/checkpoint" \
      --stop-file "$runtime/stop.request" --ready-file "$runtime/ready" </dev/null >>"$log" 2>&1 9>&- &
    printf '%s\n' "$!" >"$runtime/driver.pid"
    for ((attempt=0; attempt<90; attempt++)); do
      if pid=$(managed_pid); then
        if [[ -f "$runtime/ready" ]]; then
          printf 'Ingestion started (PID %s). Log: %s\n' "$pid" "$log"
          exit 0
        fi
      elif (( attempt > 0 )); then
        break
      fi
      sleep 1
    done
    printf 'Could not confirm ingestion startup. See %s\n' "$log" >&2
    exit 1
    ;;
  stop)
    if ! managed_pid >/dev/null; then
      echo "Ingestion is stopped."
      exit 0
    fi
    : >"$runtime/stop.request"
    for ((attempt=0; attempt<60; attempt++)); do
      if ! managed_pid >/dev/null; then
        echo "Ingestion stopped."
        exit 0
      fi
      sleep 1
    done
    printf 'Ingestion has not stopped. Check %s\n' "$log" >&2
    exit 1
    ;;
  status)
    if pid=$(managed_pid); then
      phase=starting
      if [[ -f "$runtime/ready" ]]; then phase=running; fi
      if [[ -f "$runtime/stop.request" ]]; then phase=stopping; fi
      printf 'Ingestion %s (PID %s).\n' "$phase" "$pid"
    else
      echo "Ingestion is stopped."
    fi
    printf 'Checkpoint: %s/checkpoint\nLog: %s\n' "$runtime" "$log"
    ;;
esac
