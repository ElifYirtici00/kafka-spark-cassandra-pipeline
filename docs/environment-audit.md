# Native installation compatibility audit

25 November 2026. This audit records the environment before installation. See [native infrastructure](native-infrastructure.md) for the installation and verification record.

The instructor's PDF specifies a single-node deployment for HDFS, Spark, and Cassandra, four department-named Kafka topics, and a Java Spring Boot application with MySQL and Spark-backed totals. It allows Drive or S3 as alternatives for photo storage. This project uses the existing HDFS. The PDF prohibits containers and specifies no exact software versions. The version pins below are project choices. The assignment also describes a provided POS simulator, an input for the later producer milestone. [SWE 307 Project 3 assignment](https://github.com/ozmen54/SWE307-2026/blob/main/pro3-26.pdf)

## Observed environment

| Item | Observation |
| --- | --- |
| WSL and resources | Ubuntu 22.04.5 LTS on WSL2, kernel `6.18.33.2-microsoft-standard-WSL2`, 16 logical CPUs, 15 GiB RAM with 13 GiB available, 4 GiB swap unused. The ext4 filesystem containing both projects reported 922 GiB available inside WSL. |
| Java | The audit shell resolves `java` and `javac` to GraalVM CE 22.3.0 (Java 11.0.17). Ubuntu OpenJDK 11.0.33.1 (`11.0.33.1+1`) and OpenJDK 21.0.13.1 (`21.0.13.1+2`) are also installed under `/usr/lib/jvm`. `/etc/alternatives/java` points to OpenJDK 21. |
| Python | `/usr/bin/python3` runs Python 3.10.12. |
| MySQL | Ubuntu MySQL server and client `8.0.46-0ubuntu0.22.04.5` are installed. `mysql.service` is active, `mysqld` used about 382 MiB RSS, and loopback TCP ports 3306 and 33060 were listening. No database login was needed for the audit. |
| Hadoop | Hadoop 3.3.6 is installed in `/home/yirti/projects/bigData2/hadoop-3.3.6`. No Java service process or HDFS listener was detected during the WSL host checks. |
| Gradle | Wrapper distributions 6.9.4 and 8.14.3 are already unpacked under `~/.gradle/wrapper/dists/`. The pipeline repository has no wrapper yet, and no system Gradle executable was found on `PATH`. |
| Kafka, Spark, Cassandra | No matching packages, executables on `PATH`, distributions in the installation locations inspected, or listeners on the proposed service ports were found. This was a targeted inventory of packages and common locations. |

Other WSL TCP listeners were on 22, 53, 6379, 11434, 27017, and a transient Codex port (35225). The proposed new ports below were free at the time of the Linux-side snapshot. Recheck them before startup, including Windows-side use if accessing the demo through Windows localhost.

## Hadoop reuse

**Reuse the existing Hadoop 3.3.6 distribution and HDFS namespace.** The current configuration uses `hdfs://localhost:9000`, one local worker, replication factor 1, and the existing GraalVM Java 11 at `/home/yirti/graalvm-ce-java11-22.3.0`. Both `/home/yirti/projects/bigData2/hdfs-data/namenode` and `/home/yirti/projects/bigData2/hdfs-data/datanode` contain initialized metadata with matching cluster IDs. A NameNode filesystem image and DataNode block-pool metadata are present. This is an on-disk check. Live readability and DataNode registration remain to be verified.

During the installation milestone, start the existing NameNode and DataNode against those directories without formatting HDFS or editing the `bigData2` configuration. Keep its existing checkpoint workflow and leave YARN out of this demo. First verify that the DataNode registers and that existing HDFS paths can be listed and read. Use a dedicated HDFS directory for new project photos and a dedicated schema on the existing MySQL instance when the data milestone begins. [Hadoop 3.3.6 single-node guide](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-common/SingleCluster.html)

## Proposed version pins

| Component | Proposed pin | Runtime and packaging |
| --- | --- | --- |
| Kafka broker | Apache Kafka **4.2.2**, `kafka_2.13-4.2.2.tgz` | Existing Ubuntu OpenJDK **21.0.13.1+2**. One combined KRaft broker/controller. |
| Spark | Apache Spark **3.5.10**, `spark-3.5.10-bin-hadoop3.tgz` | Eclipse Temurin **17.0.21.1+2**, existing CPython **3.10.12**, Scala binary **2.12**. Use the same Python interpreter for the driver and worker. |
| Spark Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` | Its published dependency is `org.apache.kafka:kafka-clients:3.4.1`. |
| Cassandra | Apache Cassandra **5.0.9** | Eclipse Temurin **17.0.21.1+2**. One node, replication factor 1 for project keyspaces. |
| Spark Cassandra connector | `com.datastax.spark:spark-cassandra-connector_2.12:3.5.1` | The official compatibility matrix covers Spark 3.5, Scala 2.12 and Cassandra 5.0. The connector uses Cassandra Java driver **4.18.1**. |
| Spring Boot | **4.2.0** | Existing Ubuntu OpenJDK **21.0.13.1+2**, **Gradle 8.14.3** via the project wrapper. Run Spring Boot and Spark in separate JVMs. |

- Spark 3.5.10 supports Java 17 and Python 3.10. Its published build defaults to Scala 2.12 and Hadoop client 3.3.4. Both Spark connectors use `_2.12` to match the Spark distribution. Kafka's `_2.13` suffix applies to its broker distribution. The Spark connector uses the Java Kafka client over the Kafka protocol, and Kafka's 4.2 documentation lists 3.x clients as compatible with the 4.x protocol baseline. This supports the pairing on paper. A local smoke test must still exercise Spark topic discovery, offset reads, and consumption on 4.2.2. [Spark 3.5.10 runtime requirements](https://spark.apache.org/docs/3.5.10/) · [Spark 3.5.10 build metadata](https://github.com/apache/spark/blob/v3.5.10/pom.xml) · [Published Kafka connector metadata](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.pom) · [Kafka 4.2.2 release](https://kafka.apache.org/blog/2026/09/29/apache-kafka-4.2.2-release-announcement/) · [Kafka client compatibility](https://kafka.apache.org/42/getting-started/compatibility/) · [Kafka Java support](https://kafka.apache.org/42/operations/java-version/)
- The Cassandra connector release lists the Spark 3.5 and Cassandra 5.0 families. That supports the selected patch releases on paper. Run both Spark connectors in the same application and verify Kafka ingestion, a Cassandra write, and a read with aggregation on the proposed JDK. Also verify an HDFS client read against the existing server when selecting the Spring Boot integration client. The audit did not resolve or run the combined application dependencies. [Official Spark Cassandra connector compatibility matrix](https://github.com/apache/cassandra-spark-connector#version-compatibility) · [Connector 3.5.1 release](https://github.com/apache/cassandra-spark-connector/releases/tag/v3.5.1) · [Cassandra releases](https://cassandra.apache.org/_/download.html) · [Cassandra Java support](https://cassandra.apache.org/doc/stable/cassandra/reference/java17.html)
- Spring Boot 4.2.0 supports Java 21 and Gradle 8.14.x, and Gradle 8.14.3 supports running on Java 21. The Temurin pin has a published Linux binary. Scope `JAVA_HOME` to each service launch and the project’s Gradle wrapper, leaving the global Java selection alone. [Spring Boot requirements](https://docs.spring.io/spring-boot/4.2/system-requirements.html) · [Gradle Java compatibility](https://docs.gradle.org/current/userguide/compatibility.html#java) · [Gradle 8.14.3 release](https://docs.gradle.org/8.14.3/release-notes.html) · [Temurin 17.0.21.1+2 release](https://github.com/adoptium/temurin17-binaries/releases/tag/jdk-17.0.21.1%2B2)

## Proposed native layout and capacity

Install native archives under `~/.local/opt/expense-pipeline/` in versioned directories (`kafka_2.13-4.2.2/`, `spark-3.5.10-bin-hadoop3/`, `apache-cassandra-5.0.9/`, `jdk-17.0.21.1+2/`). Keep Kafka logs and KRaft metadata, Cassandra data and commit logs, Spark work files, and streaming checkpoints under separate directories in `~/.local/state/expense-pipeline/`, outside Git. Reuse the current system MySQL, the existing Hadoop tree and data, and the existing Gradle 8.14.3 wrapper cache. Spring Boot will be built under `backend/` with the wrapper.

| Service | Proposed TCP ports | Initial memory budget |
| --- | --- | --- |
| HDFS, one NameNode and one DataNode | Existing RPC `9000`, NameNode HTTP `9870`, DataNode transfer `9866`, IPC `9867`, HTTP `9864`, SecondaryNameNode HTTP `9868` when used. The HTTP and DataNode ports are Hadoop defaults. | **1.5 GiB** allowance. Start with a 384 MiB heap per daemon if sizing is needed, including the checkpointer when active. |
| Kafka, one combined KRaft process | Broker `9092`, controller `9093`. Use replication factor 1 for project topics and internal topics, with minimum ISR 1 for this demo. | **1.25 GiB** allowance with a 768 MiB heap. |
| Cassandra, one node | Native CQL `9042`, internode `7000`, local JMX `7199`. | **2.5 GiB** allowance with a 1.5 GiB heap plus space for off-heap allocations. |
| Spark, one standalone master and one worker | Master RPC `7077`, worker RPC `7078`, master UI `18080`, worker UI `18081`, application UI starting at `4040`. Leave the master REST submission service disabled. Spark driver and block-manager ports can use free ephemeral ports for this local deployment. | **4 GiB** allowance. Budget 384 MiB heap per daemon, cap the worker at 4 cores and 2 GiB of total executor heap, and use a 768 MiB client-mode driver for the initial smoke test. Share the worker budget across jobs. |
| Spring Boot | HTTP `8080`. | **0.75 GiB** allowance with a 512 MiB heap. |
| Existing MySQL | Keep `3306` and `33060`. | **0.75 GiB** planning allowance based on observed RSS. Keep existing service settings. |
| Producer and Gradle | No inbound service port planned. | **0.75 GiB** allowance. Build before starting the full demo so builds and long-running services do not compete for memory. |

The plan budgets **11.5 GiB** of 15 GiB, leaving roughly **3.5 GiB** for WSL, other processes, filesystem cache, and transient growth. These are working budgets for the demonstration dataset. Check actual memory under load before running multiple Spark applications concurrently. Use loopback for new service endpoints and restrict the Spark UIs to local access. The stock Spark master UI would otherwise contend with Spring Boot for port 8080. [Spark standalone settings](https://spark.apache.org/docs/3.5.10/spark-standalone.html) · [Kafka KRaft roles](https://kafka.apache.org/42/operations/kraft/)
