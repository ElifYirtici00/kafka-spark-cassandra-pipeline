# Streaming expense ingestion

PySpark Structured Streaming subscribes to `accounting`, `research`, `sales`, and `operations` in one query. It processes micro-batches with a two-second trigger. It uses the verified native Spark standalone cluster and the pinned Kafka `3.5.10` and Cassandra `3.5.1` Spark connectors for Scala 2.12. [Native infrastructure](native-infrastructure.md) · [Assignment PDF](https://github.com/ozmen54/SWE307-2026/blob/33f56e3c4caf4d5a496d70e54028719a3ef4e535/pro3-26.pdf)

## Run on WSL

The four department topics must exist before ingestion starts. On a fresh broker, run `bash scripts/expense-producer.sh --count 1` after starting Kafka to create them and append the first expense. [Producer setup](expense-producer.md)

```bash
bash scripts/native-services.sh start kafka
bash scripts/native-services.sh start cassandra
bash scripts/native-services.sh start spark
bash scripts/expense-ingestion.sh start
bash scripts/expense-ingestion.sh status
bash scripts/expense-producer.sh --count 4 --seed 42
bash scripts/expense-ingestion.sh stop
```

Start creates the Cassandra schema if needed. The query uses the local checkpoint at `~/.local/state/expense-pipeline/ingestion/checkpoint`. Logs are in `~/.local/state/expense-pipeline/ingestion/console.log`. Use the same `PIPELINE_STATE_ROOT` for each lifecycle command when overriding the default. The driver holds an exclusive lock beside its checkpoint. Stop requests Spark query shutdown and waits for the driver to exit. Restart with the same command and checkpoint.

```bash
source scripts/native-env.sh
env CQLSH_PYTHON=/usr/bin/python3 "$cassandra/bin/cqlsh" 127.0.0.1 9042 -e \
  "SELECT date_time, description, item_count, payment FROM expense_project3.expenses_by_employee WHERE user_id = 7934;"
```

## Records and schema

One Kafka value contains a UTF-8 CSV record with the six fields `user_id,date_time,description,type,count,payment`. The parser handles quoted commas, doubled quotes, and line breaks within quoted fields. It requires positive employee IDs and quantities, a valid ISO-style local date and time, nonblank description and type, and a nonnegative payment with exactly two decimal places. It validates the CSV fields without querying MySQL. It keeps the original timestamp text, including fractional seconds, and parses payment as Spark `DecimalType(18,2)`. Quantity and payment are stored independently. The producer's payment already represents the full expense. [Producer format](expense-producer.md)

The local Cassandra keyspace `expense_project3` uses replication factor one in `datacenter1`. [CQL schema](../config/expense-ingestion.cql)

| Table | Primary key | Stored data |
| --- | --- | --- |
| `expenses_by_employee` | `((user_id), kafka_topic, kafka_partition, kafka_offset)` | One employee partition for retrieval. Each row stores its Kafka source identity, timestamp, description, type, item count, and decimal payment. |
| `expense_rejections` | `((kafka_topic, kafka_partition), kafka_offset)` | Original Kafka value bytes as a blob, or null for a null value, and a rejection reason. |

## Recovery and delivery

The first run reads from the earliest retained offsets. Spark stores progress in the checkpoint and resumes from it on restart. Offset loss fails the query for investigation. Keep the checkpoint and Kafka topic history together.

Each `foreachBatch` call writes valid rows and rejections with Cassandra upserts. A write error fails the batch. On restart Spark can retry an uncommitted batch, including one that already wrote some rows. The same Kafka record maps to the same Cassandra primary key, preventing duplicate rows on replay. The two Cassandra writes and Spark's checkpoint commit are separate operations, so a partial batch can be visible before retry. Topic recreation can reuse offsets, and the schema assumes topic identities remain stable. The single-node replication and unbucketed per-employee partitions are sized for the demonstration.

## Read an exact total through Spark

Supply the employee ID and the expected total for the records currently in Cassandra.

```bash
bash scripts/spark-submit-native.sh spark/verify_expense_total.py 7934 320.00
```

## Live verification

25 November 2026. Before startup, the four topics each had one partition. Their end offsets were 3 for accounting, 2 for research, 3 for sales, and 0 for operations, with all start offsets at 0. The initial catch-up matched all eight existing records in Cassandra.

A finite producer run added four records. After a clean stop and restart, the query kept the same checkpoint identity and processed three more records. The final committed offsets and Cassandra rows matched all 15 Kafka source identities and field values, including two decimal places for every payment. There were 3 accounting, 6 research, 6 sales, and 0 operations rows, with zero rejections on the project topics. Spark read two Cassandra expenses for employee 7934 and returned exactly `320.00`. A second start reused the running driver, and the active driver held its exclusive checkpoint lock.

An isolated Kafka topic and Cassandra keyspace held nine test records. Two were valid, including quoted CSV and a nine-digit fractional timestamp. Seven were malformed, including broken quoting, a bad date, zero quantity, invalid payment precision, invalid UTF-8, a null value, and too few fields. The first batch wrote the two valid expenses and then failed because the rejection table had been intentionally omitted. Spark did not commit that batch. Creating the table and retrying with the same checkpoint produced exactly two expenses and seven rejections. A full replay using a second isolated checkpoint left those counts unchanged. Each rejection matched the original bytes or null value and its reason. Spark read the two isolated payments and returned exactly `13.57`.
