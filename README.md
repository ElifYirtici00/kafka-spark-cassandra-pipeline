# kafka-spark-cassandra-pipeline

Big Data Project 3 tracks employee expenses by department and displays each employee's profile and cumulative expenses on a single web page.

The repository contains the initial scaffold and documentation. The application has not been implemented yet. Development uses WSL/Linux, native service installations, and Gradle for Java builds. See [the milestone checklist](docs/milestones.md) for progress.

## Architecture

1. MySQL stores employee records from `emp.csv` and department records from `dept.csv`.
2. A single producer generates one CSV expense record per second. It looks up the employee's department in MySQL and sends the expense to the matching Kafka topic, `accounting`, `research`, `sales`, or `operations`.

   ```csv
   user_id,date_time,description,type,count,payment
   ```

3. Spark consumes the Kafka records and stores every expense in Cassandra.
4. HDFS stores employee photos.
5. On a web request, Spring Boot retrieves the employee profile from MySQL and the photo from HDFS. Spark reads the employee's expenses from Cassandra, calculates the cumulative total, and returns it to Spring Boot.
6. A single web page displays the employee photo, name, manager name, salary, commission, department, and total expense.

## Repository layout

| Directory | Purpose |
| --- | --- |
| `backend/` | Spring Boot backend and employee web page. |
| `producer/` | CSV expense generation and Kafka routing by department. |
| `spark/` | Kafka ingestion, Cassandra writes, and cumulative expense calculations. |
| `scripts/` | Scripts for native service setup, data loading, and the demonstration. |
| `config/` | Shared configuration and example settings. |
| `docs/` | Project documentation and milestone checklist. |
