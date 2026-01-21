import csv
import json
import time
import threading
import psutil
from pathlib import Path
from confluent_kafka import Consumer, TopicPartition

class MetricsSampler:
    def __init__(
        self, 
        output_path: Path, 
        interval: float = 1.0, 
        ingestor=None,
        kafka_bootstrap=None,
        kafka_topic=None,
        kafka_group=None,
        spark_query=None,
    ):
        self.output_path = output_path
        self.interval = interval
        self._stop = threading.Event()
        self._thread = None
        self.ingestor = ingestor

        self.kafka_bootstrap = kafka_bootstrap
        self.kafka_topic = kafka_topic
        self.kafka_group = kafka_group
        self._consumer = None
        
        self.spark_query = spark_query

        self._driver_proc = psutil.Process()
        self._cpu_procs: dict[int, psutil.Process] = {}

    def _refresh_cpu_procs(self, prime: bool = False) -> None:
        """Track driver + child processes for CPU accounting."""
        try:
            procs: list[psutil.Process] = [self._driver_proc]
            procs.extend(self._driver_proc.children(recursive=True))

            for p in procs:
                pid = p.pid
                if pid not in self._cpu_procs:
                    self._cpu_procs[pid] = p
                    if prime:
                        try:
                            p.cpu_percent(interval=None)
                        except (psutil.NoSuchProcess, psutil.AccessDenied):
                            pass

            # Drop dead processes
            dead: list[int] = []
            for pid, p in self._cpu_procs.items():
                try:
                    if not p.is_running():
                        dead.append(pid)
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    dead.append(pid)
            for pid in dead:
                self._cpu_procs.pop(pid, None)
        except Exception:
            return

    def _get_spark_cpu_percent(self) -> float:
        """Total CPU% for driver + child processes.

        Note: can exceed 100% on multi-core systems.
        """
        self._refresh_cpu_procs(prime=False)
        total = 0.0
        for pid, p in list(self._cpu_procs.items()):
            try:
                total += p.cpu_percent(interval=None)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                self._cpu_procs.pop(pid, None)
        return total

    def start(self):
        self.output_path.mkdir(parents=True, exist_ok=True)
        if self.kafka_bootstrap and self.kafka_topic and self.kafka_group:
            self._consumer = Consumer({
                "bootstrap.servers": self.kafka_bootstrap,
                "group.id": self.kafka_group,
                "enable.auto.commit": False
            })
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join()

        # Close Kafka consumer
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:
                pass
    
    def _get_kafka_lag(self) -> int:
        if self._consumer is None:
            return 0

        # Prefer Spark progress-based offsets if available; Kafka committed offsets can be
        # missing (-1) with Structured Streaming, which makes lag look like "total records".
        lag_from_progress = self._get_kafka_lag_from_spark_progress()
        if lag_from_progress is not None:
            return lag_from_progress

        md = self._consumer.list_topics(self.kafka_topic, timeout=5)
        partitions = md.topics[self.kafka_topic].partitions.keys()
        tps = [TopicPartition(self.kafka_topic, p) for p in partitions]

        self._consumer.assign(tps)
        committed = self._consumer.committed(tps, timeout=5)

        total_lag = 0
        for tp in committed:
            # Get latest offset in this partition
            low, high = self._consumer.get_watermark_offsets(tp, timeout=5)
            # If there is no valid committed offset yet, treat it as "at beginning".
            # Otherwise lag will misleadingly stay at 0 forever.
            current = tp.offset
            if current is None or current < 0:
                current = low
            if high >= 0:
                total_lag += max(0, high - current)

        return total_lag

    def _parse_kafka_offsets(self, offsets_obj) -> dict[tuple[str, int], int]:
        """Parse Spark Kafka offsets structure into {(topic, partition): offset}.

        Spark progress typically provides endOffset/startOffset as a JSON string like:
          {"topicA":{"0":123,"1":456}}
        """
        if offsets_obj is None:
            return {}

        if isinstance(offsets_obj, str):
            try:
                offsets_obj = json.loads(offsets_obj)
            except Exception:
                return {}

        if not isinstance(offsets_obj, dict):
            return {}

        parsed: dict[tuple[str, int], int] = {}
        for topic, partitions in offsets_obj.items():
            if isinstance(partitions, str):
                try:
                    partitions = json.loads(partitions)
                except Exception:
                    continue

            if not isinstance(partitions, dict):
                continue

            for partition_str, offset in partitions.items():
                try:
                    partition = int(partition_str)
                    parsed[(str(topic), partition)] = int(offset)
                except Exception:
                    continue

        return parsed

    def _get_kafka_lag_from_spark_progress(self) -> int | None:
        """Compute lag using Spark query progress offsets.

        This matches what Spark has actually consumed (tracked in checkpoints), even when
        Kafka committed offsets are not used.
        """
        if self.spark_query is None or self.kafka_topic is None:
            return None

        try:
            progress = self.spark_query.lastProgress
        except Exception:
            return None

        if not progress:
            return None

        # lastProgress may be a JSON string depending on Spark version
        if isinstance(progress, str):
            try:
                progress = json.loads(progress)
            except Exception:
                return None

        sources = progress.get("sources") if isinstance(progress, dict) else None
        if not sources:
            return None

        end_offsets: dict[tuple[str, int], int] = {}
        for src in sources:
            if not isinstance(src, dict):
                continue
            end = src.get("endOffset")
            parsed = self._parse_kafka_offsets(end)
            # Keep only the topic we care about (Scenario B uses a single topic)
            for (topic, partition), offset in parsed.items():
                if topic == self.kafka_topic:
                    end_offsets[(topic, partition)] = offset

        if not end_offsets:
            return None

        total_lag = 0
        for (topic, partition), consumed_offset in end_offsets.items():
            tp = TopicPartition(topic, partition)
            try:
                low, high = self._consumer.get_watermark_offsets(tp, timeout=5)
            except Exception:
                continue

            # Offsets are "next message to read" semantics; treat lag as high - consumed.
            total_lag += max(0, high - consumed_offset)

        return total_lag

    def _get_spark_rss_bytes(self) -> int:
        """
        Returns approximate total RSS (bytes) of:
        - the current Python process (Spark driver)
        - all its child JVM processes (Spark executors in local[*])
        """
        try:
            proc = psutil.Process()
            total_rss = proc.memory_info().rss

            # Sum RSS of all child processes (JVM executors)
            for child in proc.children(recursive=True):
                try:
                    total_rss += child.memory_info().rss
                except psutil.NoSuchProcess:
                    pass

            return total_rss
        except Exception:
            return 0

    def _run(self):
        self.output_path.mkdir(parents=True, exist_ok=True)
        write_path = self.output_path / "metrics.csv"

        total_mem = psutil.virtual_memory().total  # total system RAM (bytes)

        with write_path.open('w', newline='') as f:
            writer = csv.writer(f)

            # ---------- HEADER ----------
            writer.writerow([
                "ts",
                "cpu_percent",
                "mem_percent_system",
                "spark_rss_bytes",
                "spark_rss_ratio",
                "table_bytes_all",
                "table_bytes_data",
                "table_bytes_metadata",
                "kafka_consumer_lag"
            ])

            # Prime per-process CPU measurements
            self._refresh_cpu_procs(prime=True)


            while not self._stop.is_set():
                ts = time.time()
                cpu = self._get_spark_cpu_percent()
                mem_sys = psutil.virtual_memory().percent

                spark_rss = self._get_spark_rss_bytes()
                spark_rss_ratio = spark_rss / total_mem

                # ---- STORAGE USAGE ----
                table_all = 0
                table_data = 0
                table_meta = 0

                if self.ingestor is not None:
                    try:
                        table_all = self.ingestor.get_size_in_bytes(
                            self.ingestor.table_path, "all"
                        )
                        table_data = self.ingestor.get_size_in_bytes(
                            self.ingestor.table_path, "data_only"
                        )
                        table_meta = self.ingestor.get_size_in_bytes(
                            self.ingestor.table_path, "metadata_only"
                        )
                    except Exception as e:
                        print(f"[MetricsSampler] ERROR in get_size_in_bytes: {e}")
                        table_all = table_data = table_meta = -1
                
                # ---- KAFKA CONSUMER LAG ----
                kafka_lag = 0
                if self.kafka_bootstrap and self.kafka_topic and self.kafka_group:
                    try:
                        kafka_lag = self._get_kafka_lag()
                    except Exception:
                        kafka_lag = 0

                writer.writerow([
                    ts,
                    cpu,
                    mem_sys,
                    spark_rss,
                    spark_rss_ratio,
                    table_all,
                    table_data,
                    table_meta,
                    kafka_lag
                ])

                f.flush()
                time.sleep(self.interval)

    def write_run_summary(self, summary: dict):
        write_path = self.output_path / "summary.json"
        write_path.parent.mkdir(parents=True, exist_ok=True)
        with open(write_path, "w") as f:
            json.dump(summary, f, indent=2)