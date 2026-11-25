#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"
action=${1:-}
target=${2:-all}
if [[ "$action" == build && $# == 1 ]]; then
  exec env "JAVA_HOME=$java21" "$repo/backend/gradlew" -p "$repo/backend" --no-daemon build
fi
if [[ $# -gt 2 || ! "$action" =~ ^(start|stop|status)$ || ! "$target" =~ ^(all|query|backend)$ ]]; then
  echo "Usage: bash scripts/employee-api.sh build | {start|stop|status} [all|query|backend]" >&2
  exit 2
fi

umask 077
runtime="$state/employee-api"
jar="$repo/backend/build/libs/employee-api.jar"
mkdir -p -- "$runtime"
exec 9>"$runtime/control.lock"
flock 9

if [[ "$action" == start && "$target" != query && ! -f "$jar" ]]; then
  echo "Build with bash scripts/employee-api.sh build before starting the backend." >&2
  exit 1
fi

if [[ "$target" != all ]]; then
  services=("$target")
elif [[ "$action" == stop ]]; then
  services=(backend query)
else
  services=(query backend)
fi

listener() {
  local port
  printf -v port '%04X' "$1"
  awk -v suffix=":$port" '$2 ~ (suffix "$") && $4 == "0A" { found=1 }
    END { exit !found }' /proc/net/tcp /proc/net/tcp6
}

managed_pid() {
  local name=$1 pid
  [[ -r "$runtime/$name.pid" ]] || return 1
  read -r pid <"$runtime/$name.pid" || return 1
  [[ "$pid" =~ ^[1-9][0-9]*$ && -r "/proc/$pid/environ" ]] || return 1
  grep -zFxq -- "EXPENSE_API_SERVICE=$runtime/$name" "/proc/$pid/environ" 2>/dev/null || return 1
  printf '%s\n' "$pid"
}

start_service() {
  local name=$1 pid port attempt
  local -a command
  if pid=$(managed_pid "$name"); then
    printf '%s already running (PID %s).\n' "$name" "$pid"
    return
  fi
  if [[ "$name" == query ]]; then
    port=8090
    command=(bash "$repo/scripts/spark-submit-native.sh" --driver-memory 512m --executor-memory 768m
      --conf spark.executor.cores=1 --conf spark.cores.max=1
      "$repo/spark/expense_query_service.py" --stop-file "$runtime/query.stop")
  else
    port=8080
    command=(env "PROJECT3_MYSQL_CREDENTIAL_FILE=$state/project3/mysql.env" "$java21/bin/java" -Xmx512m -jar "$jar")
  fi
  if listener "$port"; then
    printf '%s: port %s is already in use.\n' "$name" "$port" >&2
    return 1
  fi
  if [[ "$name" == query ]]; then rm -f -- "$runtime/query.stop"; fi
  nohup setsid env "EXPENSE_API_SERVICE=$runtime/$name" "${command[@]}" </dev/null >>"$runtime/$name.log" 2>&1 9>&- &
  printf '%s\n' "$!" >"$runtime/$name.pid"
  for ((attempt=0; attempt<60; attempt++)); do
    if pid=$(managed_pid "$name"); then
      if listener "$port" &&
         { [[ "$name" == backend ]] || curl -fsS --max-time 1 http://127.0.0.1:8090/health >/dev/null 2>&1; }; then
        printf '%s started on %s (PID %s).\n' "$name" "$port" "$pid"
        return
      fi
    elif ((attempt > 0)); then
      break
    fi
    sleep 1
  done
  printf '%s startup failed. See %s/%s.log\n' "$name" "$runtime" "$name" >&2
  return 1
}

stop_service() {
  local name=$1 pid attempt
  if ! pid=$(managed_pid "$name"); then
    printf '%s is stopped.\n' "$name"
    return
  fi
  if [[ "$name" == query ]]; then
    : >"$runtime/query.stop"
  else
    kill -TERM "$pid" 2>/dev/null || ! managed_pid "$name" >/dev/null
  fi
  for ((attempt=0; attempt<30; attempt++)); do
    if ! managed_pid "$name" >/dev/null; then
      printf '%s stopped.\n' "$name"
      return
    fi
    sleep 1
  done
  printf '%s is still stopping. See %s/%s.log\n' "$name" "$runtime" "$name" >&2
  return 1
}

for service in "${services[@]}"; do
  case "$action" in
    start) start_service "$service" ;;
    stop) stop_service "$service" ;;
    status)
      if pid=$(managed_pid "$service"); then
        printf '%s running (PID %s).\n' "$service" "$pid"
      else
        printf '%s stopped.\n' "$service"
      fi
      printf 'Log: %s/%s.log\n' "$runtime" "$service"
      ;;
  esac
done
