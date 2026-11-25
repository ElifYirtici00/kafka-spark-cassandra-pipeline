#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"
umask 077
exec /usr/bin/python3 "$repo/scripts/project3-data.py" "$state/project3" "$hadoop_home" "$hadoop_java" "$@"
