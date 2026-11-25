#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/native-env.sh"
umask 077
mkdir -p -- "$state/spark/local"
exec env "JAVA_HOME=$java17" SPARK_LOCAL_IP=127.0.0.1 "SPARK_LOCAL_DIRS=$state/spark/local" \
  "$spark/bin/spark-submit" --properties-file "$repo/config/spark-defaults.conf.example" --driver-memory 768m \
  --conf "spark.jars.ivy=$state/spark/ivy" --conf "spark.jars.ivySettings=$repo/config/spark-ivysettings.xml" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
  "$@"
