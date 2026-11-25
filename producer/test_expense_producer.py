import csv
import io
import random
import unittest
from datetime import datetime
from decimal import Decimal
from unittest.mock import Mock, patch

from producer import expense_producer as expenses


class ExpenseProducerTests(unittest.TestCase):
    timestamp = datetime(2026, 11, 25, 12)

    def test_csv_quoting_and_two_decimal_places(self):
        record = expenses.encode_expense(
            7521, self.timestamp, 'Lunch, "large"\nspecial', "Food", 2, Decimal("0.30")
        )
        self.assertEqual(record, '7521,2026-11-25T12:00:00.000000,"Lunch, ""large""\nspecial",Food,2,0.30')
        self.assertEqual(next(csv.reader(io.StringIO(record)))[2], 'Lunch, "large"\nspecial')

    def test_all_four_department_routes_and_employee_keys(self):
        for department, expected in ((10, "accounting"), (20, "research"), (30, "sales"), (40, "operations")):
            with self.subTest(department=department):
                topic, key, record = expenses.generate_expense([(7521, department)], random.Random(7), self.timestamp)
                employee, timestamp, description, category, count, payment = next(csv.reader([record]))
                self.assertEqual((topic, key, employee), (expected, "7521", "7521"))
                self.assertEqual(datetime.fromisoformat(timestamp), self.timestamp)
                cents = {(item, kind): unit for item, kind, unit in expenses.ITEMS}
                self.assertEqual(Decimal(payment), Decimal(int(count) * cents[description, category]).scaleb(-2))
                self.assertRegex(payment, r"^\d+\.\d{2}$")

    def test_existing_topics_are_untouched(self):
        admin = Mock()
        admin.list_topics.return_value.topics = {"accounting": Mock(), "research": Mock()}
        admin.create_topics.return_value = {}
        with patch.object(expenses, "AdminClient", return_value=admin):
            expenses.ensure_topics()
        topics = admin.create_topics.call_args.args[0]
        self.assertEqual([(topic.topic, topic.num_partitions, topic.replication_factor) for topic in topics],
                         [("sales", 1, 1), ("operations", 1, 1)])

    def test_unconfirmed_delivery_fails(self):
        producer = Mock()
        producer.flush.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "not confirmed"):
            expenses.deliver(producer, "sales", "7521", "record")

    def test_paces_globally_and_stops_cleanly(self):
        current_time = 0
        sent_at = []

        def sleep(seconds):
            nonlocal current_time
            current_time += seconds

        def deliver(_producer, topic, key, record):
            sent_at.append(current_time)

        with patch.object(expenses.time, "monotonic", side_effect=lambda: current_time), \
             patch.object(expenses.time, "sleep", side_effect=sleep), \
             patch.object(expenses, "deliver", side_effect=deliver), \
             patch.object(expenses.sys, "stderr", io.StringIO()):
            expenses.stream(Mock(), [(7521, 30), (7782, 10)], random.Random(7), None, self.timestamp,
                            lambda: len(sent_at) == 3)
        self.assertEqual(sent_at, [0, 1, 2])


if __name__ == "__main__":
    unittest.main()
