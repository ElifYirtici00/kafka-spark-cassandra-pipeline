"""Check an employee's exact payment total through the Spark Cassandra connector."""

import argparse
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("user_id", type=int)
    parser.add_argument("expected_total", type=Decimal)
    parser.add_argument("--keyspace", default="expense_project3")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Verify Project 3 expense total").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        result = (
            spark.read.format("org.apache.spark.sql.cassandra")
            .options(keyspace=args.keyspace, table="expenses_by_employee").load()
            .where(F.col("user_id") == args.user_id)
            .agg(F.count("*").alias("expenses"),
                 F.sum(F.col("payment").cast("decimal(18,2)")).alias("total"))
            .first()
        )
        if result["total"] != args.expected_total:
            raise SystemExit(f"Expected {args.expected_total}, got {result['total']} for employee {args.user_id}")
        print(f"PASS: Spark read {result['expenses']} expenses for employee {args.user_id}; total {result['total']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
