"""Stream Kafka expense CSV into the Project 3 Cassandra tables."""

import argparse
import csv
import fcntl
import io
import re
import signal
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

TOPICS = ("accounting", "research", "sales", "operations")
SOURCE = ("kafka_topic", "kafka_partition", "kafka_offset")
EXPENSE_FIELDS = ("user_id", "date_time", "description", "expense_type", "item_count", "payment")
PARSED = T.StructType([
    T.StructField("user_id", T.LongType()),
    T.StructField("date_time", T.StringType()),
    T.StructField("description", T.StringType()),
    T.StructField("expense_type", T.StringType()),
    T.StructField("item_count", T.IntegerType()),
    T.StructField("payment", T.DecimalType(18, 2)),
    T.StructField("reason", T.StringType()),
])
DATE_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?")
UNSIGNED_INT = re.compile(r"[0-9]{1,10}")
PAYMENT = re.compile(r"[0-9]{1,16}\.[0-9]{2}")


def reject(reason):
    return (None,) * len(EXPENSE_FIELDS) + (reason,)


def parse_expense(payload):
    if payload is None:
        return reject("missing_payload")
    try:
        value = payload.decode("utf-8")
    except UnicodeDecodeError:
        return reject("invalid_utf8")
    try:
        records = csv.reader(io.StringIO(value, newline=""), strict=True, skipinitialspace=True)
        fields = next(records, [])
        if next(records, None) is not None:
            return reject("multiple_csv_records")
    except csv.Error:
        return reject("invalid_csv")
    if len(fields) != 6:
        return reject("expected_six_fields")
    user, date_time, description, expense_type, count, payment = fields
    if not UNSIGNED_INT.fullmatch(user) or not 1 <= int(user) <= 2**32 - 1:
        return reject("invalid_user_id")
    if not DATE_TIME.fullmatch(date_time):
        return reject("invalid_date_time")
    try:
        # Validate the calendar date and time without truncating the stored value.
        datetime.fromisoformat(date_time[:19])
    except ValueError:
        return reject("invalid_date_time")
    if not description.strip() or not expense_type.strip():
        return reject("missing_description_or_type")
    if not UNSIGNED_INT.fullmatch(count) or not 1 <= int(count) <= 2**31 - 1:
        return reject("invalid_count")
    if not PAYMENT.fullmatch(payment):
        return reject("invalid_payment")
    return int(user), date_time, description, expense_type, int(count), Decimal(payment), None


def write_cassandra(rows, keyspace, table):
    (rows.write.format("org.apache.spark.sql.cassandra")
     .mode("append").options(keyspace=keyspace, table=table).save())


def write_batch(batch, batch_id, keyspace):
    parse = F.udf(parse_expense, PARSED)
    rows = (batch.select(*SOURCE, "payload", parse("payload").alias("parsed"))
            .select(*SOURCE, "payload", "parsed.*").persist())
    try:
        rejected = F.col("reason").isNotNull()
        counts = {row.rejected: row["count"] for row in rows.groupBy(rejected.alias("rejected")).count().collect()}
        valid_count, rejected_count = counts.get(False, 0), counts.get(True, 0)
        if valid_count:
            write_cassandra(rows.where(~rejected).select(*SOURCE, *EXPENSE_FIELDS), keyspace, "expenses_by_employee")
        if rejected_count:
            write_cassandra(rows.where(rejected).select(*SOURCE, "payload", "reason"), keyspace, "expense_rejections")
        print(f"Batch {batch_id} writes finished: {valid_count} valid, {rejected_count} rejected", flush=True)
    finally:
        rows.unpersist()


def run(args):
    stopping = False

    def request_stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    spark = SparkSession.builder.appName("Project 3 expense ingestion").config("spark.sql.shuffle.partitions", "4").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        messages = (spark.readStream.format("kafka")
                    .option("kafka.bootstrap.servers", "127.0.0.1:9092")
                    .option("subscribe", ",".join(args.topics))
                    .option("startingOffsets", "earliest")
                    .option("failOnDataLoss", "true")
                    .load()
                    .selectExpr("topic AS kafka_topic", "partition AS kafka_partition",
                                "offset AS kafka_offset", "value AS payload"))
        writer = (messages.writeStream.option("checkpointLocation", args.checkpoint.as_uri())
                  .foreachBatch(lambda batch, batch_id: write_batch(batch, batch_id, args.keyspace)))
        trigger = {"availableNow": True} if args.available_now else {"processingTime": "2 seconds"}
        query = writer.trigger(**trigger).start()
        if args.ready_file:
            args.ready_file.touch()
        print(f"Streaming query {query.id}, run {query.runId}", flush=True)
        while not stopping and not (args.stop_file and args.stop_file.exists()):
            if query.awaitTermination(1):
                break
    finally:
        try:
            if query and query.isActive:
                query.stop()
        finally:
            spark.stop()
            if args.ready_file:
                args.ready_file.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkpoint", type=Path, required=True, help="local WSL checkpoint directory outside Git")
    parser.add_argument("--keyspace", default="expense_project3")
    parser.add_argument("--topics", nargs="+", default=TOPICS)
    parser.add_argument("--available-now", action="store_true", help="process available offsets and exit")
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--ready-file", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", args.keyspace):
        parser.error("expected an unquoted Cassandra keyspace name")
    args.checkpoint = args.checkpoint.resolve()
    if args.checkpoint.is_relative_to(Path(__file__).resolve().parent.parent):
        parser.error("keep the checkpoint outside the repository")
    args.checkpoint.parent.mkdir(parents=True, exist_ok=True)
    # The lock lives beside the checkpoint and stays locked until Spark shuts down.
    with args.checkpoint.with_name(args.checkpoint.name + ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.exit(1, f"Checkpoint already in use: {args.checkpoint}\n")
        run(args)


if __name__ == "__main__":
    main()
