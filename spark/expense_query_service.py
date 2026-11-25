"""Serve on-demand Spark expense totals on the local WSL host."""

import argparse
import json
import logging
import re
import signal
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore, Lock, Thread
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

QUERY_TIMEOUT = 12
MAX_TOTALS = 10_000


class QueryError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class ExpenseTotals:
    def __init__(self, spark):
        self.spark = spark
        self.executor = ThreadPoolExecutor(max_workers=1)
        self.active = Lock()

    def aggregate(self, user_id, group):
        self.spark.sparkContext.setJobGroup(group, "Employee expense totals", interruptOnCancel=True)
        expenses = (self.spark.read.format("org.apache.spark.sql.cassandra")
                    .options(keyspace="expense_project3", table="expenses_by_employee").load())
        if user_id is not None:
            expenses = expenses.where(F.col("user_id") == user_id)
        rows = (expenses.groupBy("user_id").agg(F.sum(F.col("payment").cast("decimal(18,2)")).alias("total"))
                .limit(MAX_TOTALS + 1).collect())
        if len(rows) > MAX_TOTALS:
            raise RuntimeError("Too many employees in the expense aggregation")
        return {str(row.user_id): format(row.total, ".2f") for row in rows}

    def cancel(self, group):
        try:
            self.spark.sparkContext.cancelJobGroup(group)
        except Exception:
            logging.exception("Could not cancel the timed-out Spark job")

    def query(self, user_id):
        if not self.active.acquire(blocking=False):
            raise QueryError(503, "Spark expense query service is busy")
        group = str(uuid4())
        try:
            future = self.executor.submit(self.aggregate, user_id, group)
        except RuntimeError as error:
            self.active.release()
            raise QueryError(503, "Spark expense query service is stopping") from error
        future.add_done_callback(lambda _: self.active.release())
        try:
            return future.result(timeout=QUERY_TIMEOUT)
        except TimeoutError as error:
            Thread(target=self.cancel, args=(group,), daemon=True).start()
            raise QueryError(504, "Spark expense query timed out") from error
        except Exception as error:
            logging.exception("Spark could not calculate expense totals")
            raise QueryError(503, "Spark could not calculate expense totals") from error


class QueryHandler(BaseHTTPRequestHandler):
    def respond(self, status, body):
        data = json.dumps(body, separators=(",", ":")).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (OSError, TimeoutError):
            pass

    def do_GET(self):
        if self.path == "/health":
            self.respond(200, {"status": "ready"})
            return
        user_id = None
        if self.path.startswith("/totals/"):
            value = self.path.removeprefix("/totals/")
            if not re.fullmatch(r"[0-9]{1,10}", value) or not 1 <= int(value) <= 2**32 - 1:
                self.respond(400, {"error": "Invalid employee ID"})
                return
            user_id = int(value)
        elif self.path != "/totals":
            self.respond(404, {"error": "Unknown endpoint"})
            return
        try:
            self.respond(200, {"totals": self.server.totals.query(user_id)})
        except QueryError as error:
            self.respond(error.status, {"error": str(error)})


class QueryServer(ThreadingHTTPServer):
    request_queue_size = 8

    def __init__(self, totals):
        self.totals = totals
        self.slots = BoundedSemaphore(4)
        super().__init__(("127.0.0.1", 8090), QueryHandler)

    def get_request(self):
        connection, address = super().get_request()
        connection.settimeout(3)
        return connection, address

    def process_request(self, request, address):
        if self.slots.acquire(blocking=False):
            try:
                super().process_request(request, address)
            except Exception:
                self.slots.release()
                raise
        else:
            try:
                request.sendall(b"HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
            except OSError:
                pass
            finally:
                self.shutdown_request(request)

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stop-file", type=Path, required=True)
    args = parser.parse_args()
    stopping = False

    def stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    spark = (SparkSession.builder.appName("Project 3 expense queries")
             .config("spark.sql.shuffle.partitions", "4").config("spark.sql.ansi.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    totals = ExpenseTotals(spark)
    try:
        with QueryServer(totals) as server:
            server.timeout = 0.5
            while not stopping and not args.stop_file.exists():
                server.handle_request()
    finally:
        totals.executor.shutdown(wait=False, cancel_futures=True)
        spark.stop()


if __name__ == "__main__":
    main()
