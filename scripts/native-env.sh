#!/usr/bin/env bash
# Shared paths and version pins for the native service commands.

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
install_root=$(realpath -m -- "${PIPELINE_INSTALL_ROOT:-$HOME/.local/opt/expense-pipeline}")
state=$(realpath -m -- "${PIPELINE_STATE_ROOT:-$HOME/.local/state/expense-pipeline}")
project2=$(realpath -m -- "$HOME/projects/bigData2")
hadoop_home="${PIPELINE_HADOOP_HOME:-$project2/hadoop-3.3.6}"
hadoop_java="${PIPELINE_HADOOP_JAVA:-$HOME/graalvm-ce-java11-22.3.0}"
java21="${PIPELINE_JAVA21:-/usr/lib/jvm/java-21-openjdk-amd64}"
java17="$install_root/jdk-17.0.21.1+2"
kafka="$install_root/kafka_2.13-4.2.2"
cassandra="$install_root/apache-cassandra-5.0.9"
spark="$install_root/spark-3.5.10-bin-hadoop3"

for folder in "$install_root" "$state"; do
  case "$folder/" in
    "$repo/"*|"$project2/"*) echo "Choose installation and state directories outside both projects." >&2; exit 1 ;;
  esac
done
