########################################################################
# Benchmark Scenario B: Actual Streaming Test
########################################################################
# Kafka:
#   + Continuously produces records at a fixed rate
# Spark Structured Streaming:
#   + Processes records incrementally in steady-state
# Purpose: Measure sustainable ingestion latency, throughput,
#     utilization and Kafka consumer lag under stable load
########################################################################

import argparse
import time
from pathlib import Path

from pyspark.sql.functions import from_json, col
from datetime import datetime

from utils.settings import settings
from utils.minio_helper import create_minio_bucket, delete_minio_bucket
from utils.spark_helper import get_spark_session
from utils.lakehouse_ingestors import DeltaIngestor, HudiIngestor, IcebergIngestor
from utils.metrics_sampler import MetricsSampler
from utils.kafka_producer import WebSalesKafkaProducer
from tpcds.data_utils import WEB_SALES_SCHEMA

from pyspark.sql.types import StructType, StructField, TimestampType
from pyspark.sql.functions import avg, lit
from threading import Lock

CURRENT_TIME = datetime.now().strftime("%d-%m_%H-%M")

PAYLOAD_SCHEMA = WEB_SALES_SCHEMA
TABLE_SCHEMA = StructType(
    PAYLOAD_SCHEMA.fields + [
        StructField("event_time", TimestampType(), True)
    ]
)

def log_batch_metrics(
    batch_df,
    batch_id,
    output_path: Path,
    batch_start_ts: float | None = None,
):
    """
    Compute and log per-batch:
    - avg latency
    - records in batch
    - throughput (rps)
    """
    import time

    if batch_df.rdd.isEmpty():
        return  # skip empty batches

    now = time.time()
    batch_duration_sec = (now - batch_start_ts) if batch_start_ts is not None else None
    latency_df = batch_df.withColumn(
        "latency_sec", lit(now) - col("event_time").cast("double")
    )
    row = latency_df.select(avg("latency_sec")).first()
    avg_latency = row[0]
    record_count = batch_df.count()

    if batch_duration_sec is not None and batch_duration_sec > 0:
        throughput_rps = record_count / batch_duration_sec
    else:
        throughput_rps = 0.0

    # Append to CSV
    out_file = output_path / "batch_metrics.csv"
    first = not out_file.exists()

    with open(out_file, "a") as f:
        if first:
            f.write("batch_id,ts,records,avg_latency_sec,batch_duration_sec,throughput_rps\n")
        f.write(
            f"{batch_id},{now},{record_count},{avg_latency},{batch_duration_sec},{throughput_rps}\n"
        )


def build_streaming_query(
    parsed_stream,
    ingestor,
    workload: str,
    output_path: Path,
    batch_stats: dict,
    batch_lock: Lock,
):
    """
    Builds and returns a Spark Structured Streaming query
    for insert or upsert workloads across Delta, Iceberg, and Hudi.
    """
    write_options = ingestor.get_streaming_options()
    format_name = ingestor.format_name

    if workload == "insert":
        if format_name == "hudi":
            write_options["hoodie.datasource.write.operation"] = "bulk-insert"
        def _insert_with_metrics(batch_df, batch_id):
            if batch_df.rdd.isEmpty():
                return
            batch_start_ts = time.time()
            with batch_lock:
                batch_stats["total"] += 1
            try:
                # Write this batch manually
                (batch_df
                .write
                .format(format_name)
                .options(**write_options)
                .mode("append")
                .save(ingestor.table_path))

                # Log metrics
                log_batch_metrics(batch_df, batch_id, output_path, batch_start_ts)
            except Exception as e:
                with batch_lock:
                    batch_stats["failed"] += 1
                print(f"[ERROR] Insert batch {batch_id} failed: {e}")
                raise
        query = (
            parsed_stream.writeStream
            .foreachBatch(_insert_with_metrics)
            .option("checkpointLocation", ingestor.checkpoint_path)
            .start()
        )
    elif workload == "upsert":
        if format_name == "hudi":
            write_options["hoodie.datasource.write.operation"] = "upsert"
            def _hudi_upsert_with_metrics(batch_df, batch_id):
                if batch_df.rdd.isEmpty():
                    return
                batch_start_ts = time.time()
                with batch_lock:
                    batch_stats["total"] += 1
                try:
                    (batch_df
                    .write
                    .format("hudi")
                    .options(**write_options)
                    .mode("append")
                    .save(ingestor.table_path))

                    log_batch_metrics(batch_df, batch_id, output_path, batch_start_ts)
                except Exception as e:
                    with batch_lock:
                        batch_stats["failed"] += 1
                    print(f"[ERROR] Hudi upsert batch {batch_id} failed: {e}")
                    raise
            query = (
                parsed_stream.writeStream
                .foreachBatch(_hudi_upsert_with_metrics)
                .option("checkpointLocation", ingestor.checkpoint_path)
                .start()
            )
        else:  # Delta or Iceberg
            def _upsert_with_metrics(batch_df, batch_id):
                if batch_df.rdd.isEmpty():
                    return
                batch_start_ts = time.time()
                with batch_lock:
                    batch_stats["total"] += 1
                try:
                    # First do the actual upsert
                    ingestor.upsert_sql()(batch_df, batch_id)
                    # Then log metrics for this batch
                    log_batch_metrics(batch_df, batch_id, output_path, batch_start_ts)
                except Exception as e:
                    with batch_lock:
                        batch_stats["failed"] += 1
                    print(f"[ERROR] Upsert batch {batch_id} failed: {e}")
                    raise
            query = (
                parsed_stream.writeStream
                .foreachBatch(_upsert_with_metrics)
                .option("checkpointLocation", ingestor.checkpoint_path)
                .start()
            )
    else:
        raise ValueError(f"Unknown workload: {workload}")
    return query


def orchestrate(format_name: str, rate: int, duration_min: int, workload: str, optimized: bool):
    bucket_name = "scenario-b"
    kafka_topic = "web_sales_topic_B"
    kafka_group = "spark-streaming-scenario-b"
    batch_stats = {
        "total": 0,
        "failed": 0
    }
    batch_lock = Lock()

    # 1) Recreate MinIO bucket
    print("--- Recreating MinIO bucket ---")
    delete_minio_bucket(bucket_name)
    create_minio_bucket(bucket_name)#

    # 2) Ensure topic exists
    producer = WebSalesKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP, topic=kafka_topic, partitions=10)

    # 3) Start Spark session
    print("--- Initializing Spark Session ---")
    spark = get_spark_session(
        app_name="BenchmarkB",
        iceberg_warehouse=f"s3a://{bucket_name}/iceberg"
    )

    # 4) Choose ingestor
    if format_name == "delta":
        ingestor = DeltaIngestor(spark, settings, TABLE_SCHEMA, bucket_name, optimized=optimized)
    elif format_name == "hudi":
        ingestor = HudiIngestor(spark, settings, TABLE_SCHEMA, bucket_name, optimized=optimized)
    elif format_name == "iceberg":
        ingestor = IcebergIngestor(spark, settings, TABLE_SCHEMA, bucket_name, optimized=optimized)
    else:
        raise ValueError("format must be one of: delta, hudi, iceberg")

    print("--- Initializing empty target table ---")
    ingestor.initialize_table()

    # 5) Read from Kafka
    reader = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "latest")
        .option("group.id", kafka_group)
        #.option("enable.auto.commit", "true") 
    )

    raw_stream = reader.load()
    # parsed_stream = raw_stream.select(
    #     from_json(col("value").cast("string"), WEB_SALES_SCHEMA).alias("data")
    # ).select("data.*")
    parsed_stream = (
        raw_stream
        .select(
            from_json(col("value").cast("string"), PAYLOAD_SCHEMA).alias("data"),
            col("timestamp").alias("event_time")  # Kafka message timestamp
        )
        .select("data.*", "event_time")
    )

    # 6) Start ingestion + metrics
    output_path = Path(f"data/metrics/Scenario_B/{format_name}_{optimized}_{workload}_{CURRENT_TIME}({rate})/")
    query = build_streaming_query(
        parsed_stream=parsed_stream,
        ingestor=ingestor,
        workload=workload,
        output_path=output_path,
        batch_stats=batch_stats,
        batch_lock=batch_lock,
    )
    time.sleep(5)  # Give Spark a moment to start
    sampler = MetricsSampler(
        output_path,
        5.0,
        ingestor,
        settings.KAFKA_BOOTSTRAP,
        kafka_topic,
        kafka_group,
        spark_query=query,
    )
    print(f"--- Starting ingestion ---")
    sampler.start()
    start_time = time.time()
    #  Start continuous Kafka producer
    records_to_send = rate * duration_min * 60

    print(
        f"--- Starting Kafka perf-test: {rate} rec/s for {duration_min} min "
        f"({records_to_send} records total) ---"
    )

    producer.start_rate_production_from_jsonl(
        input_path=Path("data/raw/web_sales.jsonl"),
        rate_rps=rate,
        duration_min=duration_min,
        batch_size=1000,
    )
    producer.thread.join()

    # Let Spark consume & commit everything
    query.processAllAvailable()
    query.stop()
    sampler.stop()
    end_time = time.time()

    # 7) Aggregate results
    total_batches = batch_stats["total"]
    failed_batches = batch_stats["failed"]

    batch_error_rate = (
        failed_batches / total_batches
        if total_batches > 0 else 0.0
    )
    total_records = ingestor.read_table_df().count()
    total_time = end_time - start_time
    throughput_rps = total_records / total_time
    total_bytes = ingestor.get_size_in_bytes(ingestor.table_path, "all")
    throughput_mb_s = (total_bytes / (1024 * 1024)) / total_time

    run_summary = {
        "scenario": "Scenario_B",
        "format": format_name,
        "kafka_rate_rps": rate,
        "duration_sec": total_time,
        "records_processed": total_records,
        "throughput_rps": throughput_rps,
        "throughput_mb_s": throughput_mb_s,
        "total_bytes_written": total_bytes,
        "total_batches": total_batches,
        "failed_batches": failed_batches,
        "batch_error_rate": batch_error_rate,
        "metrics_csv": str(output_path / "metrics.csv"),
        "table_path": ingestor.table_path
    }
    sampler.write_run_summary(run_summary)

    print("\n" + "=" * 30)
    print(f"SCENARIO B COMPLETE: {format_name.upper()}")
    print(f"Kafka rate: {rate} rec/s")
    print(f"Duration: {duration_min} min")
    print(f"Throughput: {throughput_rps:.2f} rec/s")
    print("=" * 30 + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Scenario B (Baseline Streaming)")
    parser.add_argument("--format", type=str, required=True, choices=["delta", "hudi", "iceberg"])
    parser.add_argument("--rate", type=int, default=20000, help="Kafka production rate (records/sec)")
    parser.add_argument("--duration", type=int, default=3, help="Duration in minutes")
    parser.add_argument("--workload", type=str, default="insert", choices=["insert", "upsert"])
    parser.add_argument("--optimized", type=int, default=0, choices=[0, 1],
                        help="0 = out-of-the-box, 1 = tuned/MOR")
    args = parser.parse_args()

    orchestrate(args.format, args.rate, args.duration, args.workload, bool(args.optimized))