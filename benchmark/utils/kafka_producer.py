import json
import time
import threading
from pathlib import Path
from typing import Optional, Iterator

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from tpcds.data_utils import WEB_SALES_COLS

class WebSalesKafkaProducer:
    """
    Kafka producer for TPC-DS web_sales records.
    Supports:
      - finite batch production (Scenario A)
      - continuous rate-limited production
    """

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        partitions: int = 4,
        replication_factor: int = 1,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        # https://docs.confluent.io/platform/current/clients/producer.html?session_ref=direct&url_ref=https%3A%2F%2Fdocs.confluent.io%2F
        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "linger.ms": 50,
            "acks": "all",
        })

        self.stop_event = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self.delete_topic()
        self.ensure_topic(partitions, replication_factor)

    def delete_topic(self):
        """
        Delete the Kafka topic.
        """
        admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})
        if self.topic not in admin.list_topics(timeout=5).topics:
            print(f"Topic '{self.topic}' does not exist; nothing to delete")
            return
        else:
            futures = admin.delete_topics([self.topic], operation_timeout=30)

            for topic, future in futures.items():
                try:
                    future.result()
                    print(f"Topic '{topic}' deleted")
                except Exception as e:
                    print(f"Failed to delete topic '{topic}': {e}")


    def ensure_topic(self, partitions: int, replication_factor: int):
        """
        Ensure that the Kafka topic exists; create if not.
        """
        # https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#
        admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})
        topics = admin.list_topics(timeout=5).topics

        if self.topic not in topics:
            new_topic = NewTopic(
                self.topic,
                num_partitions=partitions,
                replication_factor=replication_factor,
            )
            futures = admin.create_topics([new_topic])
            for _, future in futures.items():
                try:
                    future.result()
                    print(f"Topic '{self.topic}' created")
                except Exception as e:
                    print(f"Topic creation error: {e}")

    @staticmethod
    def parse_web_sales_line(line: str) -> Optional[dict]:
        """
        Parse a single line of TPC-DS web_sales data into a dict.
        Returns None if the line is malformed.
        """
        parts = line.strip().split("|")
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
    
    @staticmethod
    # https://developer.confluent.io/get-started/python/?session_ref=https%3A%2F%2Fwww.google.com%2F&url_ref=https%3A%2F%2Fdocs.confluent.io%2Fkafka-clients%2Fpython%2Fcurrent%2Foverview.html#build-producer
    def delivery_callback(err, msg):
        if err:
            print('ERROR: Message failed delivery: {}'.format(err))

    # ------------------------------------------------------------------
    # Scenario A: finite preload
    # ------------------------------------------------------------------
    def produce_from_file(self, input_path: Path, count: int):
        """
        Produce a fixed number of records and terminate (Scenario A).
        """        
        if not input_path.exists():
            raise FileNotFoundError(input_path)

        sent = 0
        with input_path.open("r") as f:
            for line in f:
                record = self.parse_web_sales_line(line)
                if record is None:
                    continue

                self.producer.produce(
                    topic=self.topic,
                    key=str(record["ws_order_number"]),
                    value=json.dumps(record),
                    callback=self.delivery_callback,
                )

                sent += 1
                if sent % 1000 == 0:
                    self.producer.poll(0)

                if sent >= count:
                    break

        self.producer.flush()
        print(f"[Kafka] Preloaded {sent} records into {self.topic}")

    # ------------------------------------------------------------------
    # Scenario B: Continuous production
    # ------------------------------------------------------------------
    def start_rate_production_from_jsonl(
        self,
        input_path: Path,
        rate_rps: int,
        duration_min: int,
        batch_size: int = 1000,
    ):
        """
        Produce JSONL records at a fixed rate for duration_min minutes.
        Runs in a background thread.
        """
        if not input_path.exists():
            raise FileNotFoundError(input_path)

        interval = batch_size / rate_rps          # seconds per batch
        end_time = time.time() + duration_min * 60
        self.stop_event.clear()

        def _run():
            sent = 0
            next_send_time = time.perf_counter()
            with input_path.open("rb") as f:
                batch = []
                while time.time() < end_time and not self.stop_event.is_set():
                    line = f.readline()
                    # restart file when EOF
                    if not line:
                        f.seek(0)
                        continue
                    batch.append(line.rstrip(b"\n"))

                    if len(batch) == batch_size:
                        # send batch
                        for record in batch:
                            self.producer.produce(
                                topic=self.topic,
                                value=record,
                                callback=self.delivery_callback,
                            )
                        self.producer.poll(0)
                        sent += batch_size
                        batch.clear()

                        # rate control
                        next_send_time += interval
                        sleep_time = next_send_time - time.perf_counter()
                        if sleep_time > 0:
                            time.sleep(sleep_time)

            self.producer.flush()
            print(f"[Kafka] Sent {sent} records")
    
        self.thread = threading.Thread(target=_run, daemon=True)
        self.thread.start()

    def stop(self):
        """Signal the background producer thread to stop."""
        self.stop_event.set()