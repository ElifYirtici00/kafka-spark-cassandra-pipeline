# Employee expense dashboard demo

Open [the dashboard](http://127.0.0.1:8080/) to see the employee directory. It shows the photos, profiles, and expense totals returned by the live API. Set **Auto-refresh** to 15, 30, or 60 seconds, or use **Refresh** on demand. Auto-refresh starts off. After each request finishes, the dashboard waits the selected interval before sending the next one. The timestamp shows the last successful refresh. If a refresh fails, the dashboard keeps that version visible and shows a warning.

## Start and check readiness

Run the commands from the repository root in WSL. The employee data and private MySQL credential come from the existing Project 3 setup. [Employee data setup](project3-data.md) · [Native infrastructure](native-infrastructure.md)

```bash
cd /home/yirti/projects/kafka-spark-cassandra-pipeline
systemctl is-active mysql
bash scripts/native-services.sh start
bash scripts/expense-ingestion.sh start
bash scripts/employee-api.sh build
bash scripts/employee-api.sh start
bash scripts/native-services.sh status
bash scripts/expense-ingestion.sh status
bash scripts/employee-api.sh status
curl -fsS http://127.0.0.1:8090/health
curl -fsS http://127.0.0.1:8080/api/employees
cmd.exe /c start "" http://127.0.0.1:8080/
```

If MySQL reports inactive, run `sudo systemctl start mysql` before proceeding. On a fresh broker, run `bash scripts/expense-producer.sh --count 1` after native service startup to create the department topics before starting ingestion. [Producer setup](expense-producer.md)

`build` uses the Gradle Wrapper and writes the executable JAR. `start` runs the built backend and the persistent Spark query service. To load a newly built JAR into an already running service, run `bash scripts/employee-api.sh stop backend` followed by `bash scripts/employee-api.sh start backend`. Ingestion continues on its original checkpoint.

## Generate and trace expenses

Record a total from the dashboard, then append four sample expenses. The producer prints each Kafka topic, partition, offset, employee key, and CSV record after delivery.

```bash
bash scripts/expense-producer.sh --count 4 --seed 2
tail -n 20 ~/.local/state/expense-pipeline/ingestion/console.log
```

After ingestion finishes writing the new batch, click **Refresh**. Totals are computed from the payment column of the expenses already in Cassandra. An ingestion batch can be partially visible.

```bash
source scripts/native-env.sh
env JAVA_HOME="$java21" LOG_DIR="$state/logs/kafka" "$kafka/bin/kafka-topics.sh" \
  --bootstrap-server 127.0.0.1:9092 --list
env JAVA_HOME="$java21" LOG_DIR="$state/logs/kafka" "$kafka/bin/kafka-console-consumer.sh" \
  --bootstrap-server 127.0.0.1:9092 --topic accounting --from-beginning \
  --max-messages 1 --timeout-ms 10000 --formatter-property print.key=true
env CQLSH_PYTHON=/usr/bin/python3 "$cassandra/bin/cqlsh" 127.0.0.1 9042 -e \
  'SELECT kafka_topic, kafka_partition, kafka_offset, description, item_count, payment FROM expense_project3.expenses_by_employee WHERE user_id = 7934;'
curl -fsS http://127.0.0.1:8090/totals/7934
curl -fsS http://127.0.0.1:8080/api/employees/7934
```

The first curl calls the local Spark service directly. The second calls Spring Boot, which reads the profile from MySQL and requests the total from that same Spark service. Open the [Spark master UI](http://127.0.0.1:18080/) and follow the **Project 3 expense queries** application link to see the job when a profile request runs. [Employee API data flow](employee-api.md)

The `operations` topic can be empty because the instructor's roster assigns no employees to that department.

## Show the API and photo storage

In Postman, send GET requests to these URLs with an empty request body.

| URL | Response |
| --- | --- |
| `http://127.0.0.1:8080/api/employees` | All profiles with Spark totals. |
| `http://127.0.0.1:8080/api/employees/7934` | MILLER's profile and total. |
| `http://127.0.0.1:8080/api/employees/7934/photo` | MILLER's JPEG. |

The data verifier prints each `photo_path` selected from MySQL. Read MILLER's file directly from HDFS, then compare the hash with the API response.

```bash
bash scripts/project3-data.sh verify
source scripts/native-env.sh
photo=$(mktemp /tmp/miller.XXXXXXXX.jpg)
env JAVA_HOME="$hadoop_java" HADOOP_CONF_DIR="$hadoop_home/etc/hadoop" \
  "$hadoop_home/bin/hdfs" dfs -cat /project3/employees/miller.jpg >"$photo"
file "$photo"
sha256sum "$photo"
curl -fsS http://127.0.0.1:8080/api/employees/7934/photo | sha256sum
```

## Stop the demo

Press Ctrl+C if a continuous producer is running in your terminal. Then stop the managed processes in reverse dependency order. HDFS and MySQL are shared with the existing setup and can remain running.

```bash
bash scripts/employee-api.sh stop
bash scripts/expense-ingestion.sh stop
bash scripts/native-services.sh stop spark
bash scripts/native-services.sh stop cassandra
bash scripts/native-services.sh stop kafka
```

## Verification record

25 November 2026. The Java 21 Gradle Wrapper build packaged the static dashboard into the Spring Boot application. Native headless Chromium rendered the actual page at 1440, 390, and 320 pixels wide. All 14 profiles, all seven columns, and the narrow-screen cards passed checks for the expected values, two-decimal formatting, and horizontal overflow. All 14 JPEG responses matched the instructor archive's SHA-256 hashes. The rendered data preserved KING's null manager, blank commissions, and TURNER's actual zero commission.

Four acknowledged Kafka events increased the Cassandra row count from 21 to 25. Independent reads matched the four Kafka source identities and payments. Manual refresh updated the dashboard by exactly `155.45` for employee 7499, `120.00` for 7844, `4480.00` for 7900, and `90.00` for 7934. Browser testing held a real API response across multiple 15-second intervals and confirmed only one request was active. Enabling and disabling auto-refresh and updating the last successful timestamp worked.

A real temporary Spark query outage returned HTTP 503. The existing page retained all profiles, totals, and the last successful timestamp with a visible stale warning. A fresh page showed an error, and the restored service recovered on refresh. Browser fixtures checked loading, an empty response, broken photos, literal rendering of text containing markup, and the distinction between null and zero.

The backend, Spark query service, native Spark master and worker, Kafka, Cassandra, HDFS NameNode and DataNode, and MySQL remained running after verification. The ingestion driver and original checkpoint stayed unchanged. The finite producer exited, and the four new expenses remain stored. Browser checks covered Chromium. Each dashboard tab serializes its own requests, and the shared Spark query service can report busy if another tab is querying.
