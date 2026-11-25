#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"
python="$repo/producer/.venv/bin/python"
if [[ ! -x "$python" ]]; then
  echo "Set up the producer virtual environment as described in docs/expense-producer.md." >&2
  exit 1
fi
cd "$repo"
export PROJECT3_MYSQL_CREDENTIAL_FILE="$state/project3/mysql.env"
exec "$python" -m producer.expense_producer "$@"
