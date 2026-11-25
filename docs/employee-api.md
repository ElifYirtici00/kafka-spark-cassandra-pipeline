# Employee API

Spring Boot 4.2.0 runs on Java 21 with the Gradle 8.14.3 Wrapper. Its 4.2.0 dependency platform pins MySQL Connector/J 26.10.0. The wrapper is checked against Gradle's published checksums. [Spring Boot requirements](https://docs.spring.io/spring-boot/4.2/system-requirements.html) · [Gradle release checksums](https://gradle.org/release-checksums/)

## Run on WSL

Start the existing MySQL, HDFS, Kafka, Cassandra, Spark, and ingestion services as needed. An already running ingestion job can remain active throughout. The backend reuses the private credential file from the employee data setup. [Native infrastructure](native-infrastructure.md) · [Employee data setup](project3-data.md) · [Ingestion lifecycle](expense-ingestion.md)

```bash
bash scripts/employee-api.sh build
bash scripts/employee-api.sh start
bash scripts/employee-api.sh status
bash scripts/employee-api.sh stop
```

Append `query` or `backend` to a lifecycle command to control just that process. Logs are in `~/.local/state/expense-pipeline/employee-api/`. Both HTTP listeners use loopback. Spring Boot listens on `127.0.0.1:8080` and the Spark query service listens on `127.0.0.1:8090`.

## Call the API

Use the same URLs with the GET method in Postman. Profile responses are JSON and photo responses are JPEG.

```bash
curl -fsS http://127.0.0.1:8080/api/employees
curl -fsS http://127.0.0.1:8080/api/employees/7934
curl -fsS http://127.0.0.1:8080/api/employees/7934/photo -o /tmp/miller.jpg
```

| Endpoint | Response |
| --- | --- |
| `GET /api/employees` | All MySQL employees with totals from one Spark aggregation request. |
| `GET /api/employees/{employeeId}` | Employee ID, name, manager name, salary, commission, department, photo URL, and total expense. |
| `GET /api/employees/{employeeId}/photo` | JPEG bytes fetched from the stored HDFS path. |

Missing managers and commissions return JSON `null`. Amounts are JSON numbers with two decimal places. An employee whose successful Spark query finds no expenses receives `0.00`. Invalid IDs return HTTP 400. Unknown employees and missing photos return 404. Dependency failures and Spark contention return 503. Query and HDFS read timeouts return 504.

## Data flow and limits

For a profile request, Spring Boot reads MySQL using parameterized employee lookups and calls the local Spark query service. A long-lived SparkSession reads the Cassandra expense table anew for each request, filters by employee where applicable, and sums the decimal payment column in Spark. Spring Boot combines those results with MySQL employee data and returns the JSON response. Totals reflect data already ingested into Cassandra. An ingestion batch in progress can be partially visible. [Assignment PDF](https://github.com/ozmen54/SWE307-2026/blob/33f56e3c4caf4d5a496d70e54028719a3ef4e535/pro3-26.pdf)

The photo endpoint resolves the MySQL path by employee ID. It opens the file through the existing WebHDFS NameNode and follows only the local DataNode redirect for that same path. The service accepts JPEGs up to 2 MiB from `/project3/employees`. [WebHDFS OPEN](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/WebHDFS.html#Open_and_Read_a_File)

The query service runs one Spark request at a time, with a 12-second deadline and cancellation on timeout. It uses a 512 MiB driver and a one-core, 768 MiB executor. Together with ingestion, the worker uses 3 of 4 cores and 1,792 of 2,048 MiB of executor memory. The Spring Boot heap is capped at 512 MiB. An all-employee request scans the expense table and rejects results exceeding 10,000 employee totals.

## Live verification

25 November 2026. The verified Gradle Wrapper built and ran Spring Boot on Java 21. The list and individual endpoints matched all 14 profiles, including manager names, departments, salary, commission, and nulls. All 14 photo endpoints returned JPEGs whose SHA-256 hashes matched the instructor's archive.

The initial Cassandra snapshot contained 15 expenses. The API matched independently summed Cassandra payments and returned `0.00` for four employees with no expenses. Six additional Kafka records brought the count to 21. The API matched all resulting totals, including increases of `350.00` for employee 7369, `120.00` for 7499, `80.00` for 7521, `345.00` for 7698, and `180.00` for 7902. Five list requests succeeded while the first new ingestion batch was in flight.

Invalid and unknown IDs returned 400 and 404, including when a photo request accepted JPEG. Concurrent list requests produced both successful responses and explicit 503 responses when the query service was busy. With the Spark query service stopped, both profile endpoints returned 503, including for a known employee with no expenses, while the tested photo endpoint remained available. The query service and the backend were restored. The ingestion process and checkpoint identity stayed the same.
