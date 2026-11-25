# Expense producer

The Python console producer loads employee IDs and their departments from the Project 3 MySQL database at startup. Each Kafka value is one UTF-8 CSV record with no header. The key is the employee ID encoded as text. The timestamp uses the sample's ISO-style `T` separator with six fractional digits, and the payment is the quantity times the unit price, expressed with two decimal places. The PDF calls the first field `user_id`, and the sample labels it `empno`. Both refer to the employee primary key. [Assignment PDF](https://github.com/ozmen54/SWE307-2026/blob/33f56e3c4caf4d5a496d70e54028719a3ef4e535/pro3-26.pdf) · [Instructor expense sample](https://github.com/ozmen54/SWE307-2026/blob/33f56e3c4caf4d5a496d70e54028719a3ef4e535/expense.csv)

```csv
user_id,date_time,description,type,count,payment
```

| MySQL department | Kafka topic |
| --- | --- |
| 10 | `accounting` |
| 20 | `research` |
| 30 | `sales` |
| 40 | `operations` |

Startup creates any missing topics with one partition and replication factor one. Existing topics and messages are preserved. The current roster has no Operations employees, so the producer creates that topic and sends it no records.

## Run on WSL

Use the MySQL credential from the [employee data setup](project3-data.md). Install the pinned client into the ignored virtual environment once.

```bash
/usr/bin/python3 -m venv producer/.venv
producer/.venv/bin/python -m pip install -r producer/requirements.txt
bash scripts/native-services.sh start kafka
bash scripts/expense-producer.sh
```

Run one producer for a single stream of one expense per second across all topics. Slow Kafka acknowledgements delay the next expense. The producer enables idempotence and requires broker acknowledgement for each record. After delivery, it prints tab-separated topic, partition, offset, key, and CSV value. Press Ctrl+C to stop generating expenses and let any in-flight delivery finish.

Use `--count` to stop after a fixed number of confirmed records. Use `--seed` to repeat the employee and purchase choices for the same roster. Add `--start-time` to repeat the timestamp sequence as well. These commands append to the department topics.

```bash
bash scripts/expense-producer.sh --count 8 --seed 2 --start-time 2026-11-25T12:00:00
producer/.venv/bin/python -m unittest -v producer.test_expense_producer
```

## Inspect Kafka

```bash
source scripts/native-env.sh
env JAVA_HOME="$java21" LOG_DIR="$state/logs/kafka" "$kafka/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list
env JAVA_HOME="$java21" LOG_DIR="$state/logs/kafka" "$kafka/bin/kafka-console-consumer.sh" --bootstrap-server 127.0.0.1:9092 --topic sales --from-beginning --max-messages 3 --timeout-ms 10000 --formatter-property print.key=true
```

## Verification

25 November 2026. Five unit tests passed, covering CSV quoting, monetary formatting, all four department mappings, creation of missing topics, unconfirmed delivery, and producer pacing and stop behavior.

The finite run above appended exactly eight records to Kafka 4.2.2 across four topics. Consumer reads matched each acknowledged key and CSV value byte for byte at its partition and offset. All eight employee IDs and routes matched MySQL. The totals were three in `accounting`, two in `research`, three in `sales`, and zero in `operations`. The eight test records remain in Kafka. The Project 3 data verifier also passed against all 14 employees, four departments, and 14 HDFS photos.
