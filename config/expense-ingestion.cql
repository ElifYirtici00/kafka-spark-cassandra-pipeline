CREATE KEYSPACE IF NOT EXISTS expense_project3
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};

CREATE TABLE IF NOT EXISTS expense_project3.expenses_by_employee (
    user_id bigint,
    kafka_topic text,
    kafka_partition int,
    kafka_offset bigint,
    date_time text,
    description text,
    expense_type text,
    item_count int,
    payment decimal,
    PRIMARY KEY ((user_id), kafka_topic, kafka_partition, kafka_offset)
);

CREATE TABLE IF NOT EXISTS expense_project3.expense_rejections (
    kafka_topic text,
    kafka_partition int,
    kafka_offset bigint,
    payload blob,
    reason text,
    PRIMARY KEY ((kafka_topic, kafka_partition), kafka_offset)
);
