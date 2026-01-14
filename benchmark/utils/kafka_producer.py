import json
from pathlib import Path
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from tpcds.data_utils import WEB_SALES_COLS


def parse_web_sales_line(line: str) -> dict:
    """
    Parses a single line from TPC-DS web_sales.dat into a dict.
    Args:
        line (str): a line from web_sales.dat
    Returns:
        dict: parsed record or None if line is malformed
    """
    parts = line.strip().split('|')
    if len(parts) < len(WEB_SALES_COLS):
        return None
    record = {}
    for i, col in enumerate(WEB_SALES_COLS):
        raw = parts[i]
        # Empty field
        if raw == "" or raw is None:
            record[col] = None
            continue
        # If already numeric, keep it
        if isinstance(raw, (int, float)):
            record[col] = raw
            continue
        # Ensure string
        raw = str(raw).strip()
        # Try int
        try:
            record[col] = int(raw)
            continue
        except ValueError:
            pass
        # Try float
        try:
            record[col] = float(raw)
            continue
        except ValueError:
            pass
        # Fallback to string
        record[col] = raw
    return record


def produce_web_sales_file(input_path: Path, count: int, topic: str, bootstrap: str):
    # https://docs.confluent.io/platform/current/clients/producer.html?session_ref=direct&url_ref=https%3A%2F%2Fdocs.confluent.io%2F
    conf = {
        'bootstrap.servers': bootstrap,
        'linger.ms': 50,
        'acks': 'all',
    }
    producer = Producer(conf)

    # https://developer.confluent.io/get-started/python/?session_ref=https%3A%2F%2Fwww.google.com%2F&url_ref=https%3A%2F%2Fdocs.confluent.io%2Fkafka-clients%2Fpython%2Fcurrent%2Foverview.html#build-producer
    def delivery_callback(err, msg):
        if err:
            print('ERROR: Message failed delivery: {}'.format(err))

    # https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#
    # Ensure topic exists
    admin = AdminClient({'bootstrap.servers': bootstrap})
    topics  = admin.list_topics(timeout=5).topics
    if topic not in topics:
        print(f"Creating topic '{topic}'")
        new_topic = NewTopic(topic, num_partitions=4, replication_factor=1)
        futures = admin.create_topics([new_topic])
        for _, future in futures.items():
            try:
                future.result()
                print(f"Topic '{topic}' created")
            except Exception as e:
                print(f"Topic creation error: {e}")

    if not input_path.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")
    sent = 0
    with input_path.open('r') as f:
        for line in f:
            rec = parse_web_sales_line(line)
            if rec is None:
                continue
            producer.produce(
                topic=topic, 
                value=json.dumps(rec), 
                key=str(rec["ws_order_number"]),
                callback=delivery_callback,
            )
            sent += 1
            if sent % 1000 == 0:
                producer.poll(0) # serve delivery callbacks
            if sent >= count:
                break
    # Block until the messages are delivered.
    producer.flush()
    print(f"Done. Total sent: {sent}")