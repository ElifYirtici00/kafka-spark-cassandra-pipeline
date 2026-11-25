"""Generate one expense per second and send it to the employee's Kafka topic."""

import argparse
import csv
import io
import os
import random
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from scripts.project3_mysql import mysql, password_from

BROKER = "127.0.0.1:9092"
TOPICS = {10: "accounting", 20: "research", 30: "sales", 40: "operations"}
ITEMS = (
    ("Banana", "Food", 9000),
    ("Biscuit", "Food", 4500),
    ("Chocolate", "Food", 1345),
    ("Cinema", "Entertainment", 4000),
    ("Fridge", "Appliances", 224000),
    ("Tea", "Food", 15545),
    ("Theatre", "Entertainment", 25000),
    ("TV", "Appliances", 128045),
    ("Wrench", "Hardware", 11500),
)


def load_employees(credentials):
    sql = """
        SELECT employee.empno, department.deptno
        FROM employees AS employee
        JOIN departments AS department ON department.deptno = employee.deptno
        ORDER BY employee.empno;
    """
    rows = mysql(password_from(credentials), sql).splitlines()
    employees = []
    for row in rows:
        employee, department = map(int, row.split("\t"))
        if department not in TOPICS:
            raise ValueError(f"Employee {employee} has unmapped department {department}.")
        employees.append((employee, department))
    if not employees:
        raise ValueError("No employees found. Load the Project 3 data first.")
    return employees


def ensure_topics():
    admin = AdminClient({"bootstrap.servers": BROKER})
    existing = admin.list_topics(timeout=10).topics
    missing = [NewTopic(topic, num_partitions=1, replication_factor=1)
               for topic in TOPICS.values() if topic not in existing]
    if missing:
        for future in admin.create_topics(missing, request_timeout=10).values():
            try:
                future.result()
            except KafkaException as error:
                if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise


def encode_expense(employee, timestamp, description, category, count, payment):
    output = io.StringIO(newline="")
    csv.writer(output).writerow((employee, timestamp.isoformat(timespec="microseconds"),
                                 description, category, count, f"{payment:.2f}"))
    return output.getvalue().removesuffix("\r\n")


def generate_expense(employees, rng, timestamp):
    employee, department = rng.choice(employees)
    description, category, unit_cents = rng.choice(ITEMS)
    count = rng.randint(1, 3)
    payment = Decimal(count * unit_cents).scaleb(-2)
    return TOPICS[department], str(employee), encode_expense(employee, timestamp, description, category, count, payment)


def deliver(producer, topic, key, value):
    result = None

    def on_delivery(error, message):
        nonlocal result
        result = error, message

    producer.produce(topic, key=key.encode("ascii"), value=value.encode("utf-8"), on_delivery=on_delivery)
    if producer.flush(15) or result is None:
        raise RuntimeError(f"Delivery to {topic} was not confirmed")
    error, message = result
    if error is not None:
        raise KafkaException(error)
    print(f"{topic}\t{message.partition()}\t{message.offset()}\t{key}\t{value}", flush=True)


def stream(producer, employees, rng, count, start_time, stopping):
    sent = 0
    next_send = time.monotonic()
    while not stopping() and (count is None or sent < count):
        remaining = next_send - time.monotonic()
        if remaining > 0:
            time.sleep(remaining)
        if stopping():
            break
        timestamp = datetime.now() if start_time is None else start_time + timedelta(seconds=sent)
        next_send = time.monotonic() + 1
        deliver(producer, *generate_expense(employees, rng, timestamp))
        sent += 1
    print(f"Confirmed {sent} expense records.", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, help="stop after this many confirmed deliveries")
    parser.add_argument("--seed", type=int, help="repeat the same random choices for the same employee roster")
    parser.add_argument("--start-time", type=datetime.fromisoformat, metavar="ISO_DATETIME",
                        help="use a fixed initial timestamp for reproducible records")
    args = parser.parse_args()
    if args.count is not None and args.count < 1:
        parser.error("--count must be positive")

    stopped = False

    def stop(_signal, _frame):
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    credentials = os.environ.get("PROJECT3_MYSQL_CREDENTIAL_FILE")
    if not credentials:
        parser.error("run through scripts/expense-producer.sh")
    try:
        employees = load_employees(Path(credentials))
        ensure_topics()
        producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                             "acks": "all", "message.timeout.ms": 10000})
        stream(producer, employees, random.Random(args.seed), args.count, args.start_time, lambda: stopped)
    except (KafkaException, RuntimeError, ValueError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Expense producer failed: {error}\n")


if __name__ == "__main__":
    main()
