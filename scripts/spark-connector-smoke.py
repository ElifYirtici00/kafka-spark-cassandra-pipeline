import sys
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F

topic, keyspace = sys.argv[1:]
spark = SparkSession.builder.appName("Expense pipeline connector smoke test").getOrCreate()
try:
    table = {"keyspace": keyspace, "table": "records"}
    messages = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "127.0.0.1:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    schema = "record_id INT, description STRING, quantity INT, payment DECIMAL(10,2)"
    records = messages.select(F.from_json(F.col("value").cast("string"), schema).alias("record"))
    (
        records.select("record.*")
        .write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(**table)
        .save()
    )

    total = (
        spark.read.format("org.apache.spark.sql.cassandra")
        .options(**table)
        .load()
        .where(F.col("record_id") == 307)
        .agg(F.sum(F.col("payment").cast("decimal(10,2)")).alias("total"))
        .first()
    )
    if total["total"] != Decimal("12.34"):
        raise RuntimeError(f"Expected a Cassandra-backed Spark total of 12.34, got {total['total']!r}")
    print("PASS: Spark read the Cassandra row and aggregated payment to 12.34")
finally:
    spark.stop()
