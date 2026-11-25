# Native infrastructure

The instructor's assignment specifies single-node HDFS, Spark, and Cassandra, Kafka, MySQL, and a Java Spring Boot application. It allows Drive or S3 as alternatives for photo storage. This project uses the existing HDFS. The assignment prohibits containers and gives no exact software versions. One combined Kafka broker/controller, one standalone Spark master and worker, and Gradle are project choices. [SWE 307 Project 3 assignment](https://github.com/ozmen54/SWE307-2026/blob/main/pro3-26.pdf)

## Versions and configuration

These settings target Ubuntu 22.04.5 on WSL2. The installer verified the published SHA-512 digests for the Kafka, Spark, and Cassandra archives and the published SHA-256 digest for Temurin. It installs under `~/.local/opt/expense-pipeline/`. Each installed directory contains a checksum receipt. Service logs, PID files, and new runtime data live in `~/.local/state/expense-pipeline/`.

| Component | Version and per-service runtime | TCP ports | Memory |
| --- | --- | --- | --- |
| Existing HDFS | Hadoop 3.3.6, `~/graalvm-ce-java11-22.3.0` (Java 11.0.17); configuration and data under `~/projects/bigData2/` | RPC 9000, NameNode UI 9870, DataNode 9864/9866/9867 | 384 MiB heap per daemon, 1.5 GiB planning allowance |
| Kafka | 4.2.2, `/usr/lib/jvm/java-21-openjdk-amd64` (21.0.13.1+2) | Broker 9092, KRaft controller 9093 | 768 MiB heap, 1.25 GiB allowance |
| Cassandra | 5.0.9, `~/.local/opt/expense-pipeline/jdk-17.0.21.1+2` | CQL 9042, internode 7000, local JMX 7199 | 1.5 GiB heap, 2.5 GiB allowance |
| Spark | 3.5.10, Temurin 17.0.21.1+2, Scala 2.12.18 (binary 2.12), Python 3.10.12 at `/usr/bin/python3` | RPC 7077/7078, UIs 18080/18081, application UI from 4040 | 384 MiB per daemon, worker limited to 4 cores and 2 GiB of executor heap, smoke test driver 768 MiB and executor 1 GiB. Allowance 4 GiB |
| Existing MySQL | Ubuntu MySQL 8.0.46 | 3306, 33060 | 0.75 GiB allowance |
| Employee API | Spring Boot 4.2.0, Ubuntu Java 21.0.13.1+2, Gradle Wrapper 8.14.3 | HTTP 8080 | 512 MiB heap, 0.75 GiB allowance |
| Spark query service | Same Spark cluster, Temurin 17, and Python as ingestion | HTTP 8090 | 512 MiB driver, one core and 768 MiB executor inside the Spark budget |

The audit allocates 11.5 GiB including the future producer and Gradle, leaving about 3.5 GiB for WSL and other processes. Review the [environment audit](environment-audit.md) for the compatibility sources and full budget. Spark resolves the exact artifacts `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` and `com.datastax.spark:spark-cassandra-connector_2.12:3.5.1` for the smoke test. Kafka's 2.13 distribution suffix applies to the broker itself. [Spark Kafka dependency](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.pom) · [Kafka compatibility](https://kafka.apache.org/42/getting-started/compatibility/) · [Spark Cassandra compatibility](https://github.com/apache/cassandra-spark-connector#version-compatibility) · [Spring Boot requirements](https://docs.spring.io/spring-boot/4.2/system-requirements.html)

## Commands

```bash
bash scripts/install-native.sh
bash scripts/native-services.sh start
bash scripts/native-services.sh status
bash scripts/verify-native.sh
bash scripts/native-services.sh stop
```

Install as your regular WSL user. The services script accepts `hdfs`, `kafka`, `cassandra`, and `spark` as optional second arguments. The verification script accepts `hdfs` or `pipeline` to run part of the suite. If an unmanaged process already owns a service port, startup stops at that service and reports the conflict. Stop sends SIGTERM only to processes identified as started by this script. Start and stop leave the system MySQL service alone. The existing HDFS NameNode and DataNode use their original configuration and data directories. The script launches them directly and runs no HDFS formatting step.

Defaults can be overridden per invocation with `PIPELINE_INSTALL_ROOT`, `PIPELINE_STATE_ROOT`, `PIPELINE_JAVA21`, `PIPELINE_HADOOP_HOME`, and `PIPELINE_HADOOP_JAVA`. Use the same state path for start, status, verification, and stop. The first Spark verification needs network access to resolve connector dependencies. The local Cassandra configuration disables automatic snapshots when dropping tables or keyspaces, so disposable test tables can be removed by dropping their dedicated keyspace.

## Verification record

25 November 2026. The live checks reused the installed distributions and running WSL services. CLI output confirmed Hadoop 3.3.6, Kafka 4.2.2, Spark 3.5.10 with Scala 2.12.18, and Python 3.10.12. Cassandra reported 5.0.9 over CQL. The running JVM executable paths and heap flags matched the settings above, and Gradle 8.14.3 launched on Java 21. The shell's Java still resolves to GraalVM Java 11, and the system alternative still points to Ubuntu OpenJDK 21.

All fixed infrastructure ports in the table were observed listening. HDFS RPC, MySQL, the Kafka broker and controller, Cassandra, and the Spark standalone RPC and UI ports listened on loopback. The existing Hadoop HTTP and DataNode listeners retained their wildcard binds. Kafka's JVM also opened an ephemeral socket for local JMX. The Spring Boot port 8080 and Spark master REST port 6066 had no listeners.

| Check | Result |
| --- | --- |
| Archive integrity | Passed. The four installed distributions had checksum receipts from the original installation. |
| MySQL | Passed. MySQL 8.0.46 was active on ports 3306 and 33060. The TCP probe reached the server and received an authentication response. |
| Existing HDFS | Passed. One DataNode registered against the existing NameNode, and three existing files were readable. |
| Temporary HDFS write and read | Passed. The uploaded bytes matched the read-back. |
| Kafka | Passed. A dedicated single-partition topic accepted and returned the exact test message. |
| Cassandra | Passed. A CQL write and read succeeded in a dedicated test keyspace. |
| Spark standalone | Passed. The master reported one live worker with four cores and 2 GiB. |
| Kafka → Spark → Cassandra | Passed. The two pinned Spark connectors ran in the same standalone job. Spark read back the Cassandra row and returned a payment sum of `12.34`. A separate CQL read-back matched all four fields of the Kafka record. |
| Cleanup | Passed. The disposable HDFS directory, Kafka topic, and Cassandra keyspace were removed. |

This infrastructure smoke test uses a bounded Kafka read and a disposable Cassandra table. [Continuous ingestion guide](expense-ingestion.md)
