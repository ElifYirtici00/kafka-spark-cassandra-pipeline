# kafka-spark-cassandra-pipeline

Big Data Project 3 tracks employee expenses by department and displays each employee's profile and cumulative expenses on a single web page.

Development uses WSL/Linux, native service installations, and Gradle for Java builds. See the [native infrastructure guide](docs/native-infrastructure.md), [employee data setup](docs/project3-data.md), [expense producer guide](docs/expense-producer.md), [streaming ingestion guide](docs/expense-ingestion.md), [employee API guide](docs/employee-api.md), and [milestone checklist](docs/milestones.md).

The dashboard runs at `http://127.0.0.1:8080/`. The [presentation guide](docs/final-demo.md) covers startup, generating and tracing expenses, and the final verification.

## Architecture

1. MySQL stores employee records from `emp.csv` and department records from `dept.csv`.
2. A single Python POS producer generates one CSV expense record per second. It reads employee IDs and departments from MySQL and routes each expense to the matching Kafka topic, `accounting`, `research`, `sales`, or `operations`.

   ```csv
   user_id,date_time,description,type,count,payment
   ```

3. Spark Structured Streaming writes valid expenses and rejected payloads to separate Cassandra tables.
4. HDFS stores employee photos.
5. The Spring Boot API retrieves employee profiles from MySQL and serves photos from HDFS. Its local Spark query service calculates expense totals from Cassandra on demand.
6. A single web page displays the employee photo, name, manager name, salary, commission, department, and total expense.

## Repository layout

| Directory | Purpose |
| --- | --- |
| `backend/` | Spring Boot employee API, static dashboard, and Gradle Wrapper. |
| `producer/` | CSV expense generation and Kafka routing by department. |
| `spark/` | Kafka ingestion, Cassandra writes, and cumulative expense calculations. |
| `scripts/` | Scripts for native service setup, data loading, and the demonstration. |
| `config/` | Shared configuration and example settings. |
| `docs/` | Project documentation and milestone checklist. |
