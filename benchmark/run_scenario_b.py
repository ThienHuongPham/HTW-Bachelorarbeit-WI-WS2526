########################################################################
# Benchmark Scenario B: Actual Streaming Test
########################################################################
# Kafka:
#   + Continuously produces records at a fixed rate
# Spark Structured Streaming:
#   + Uses processingTime trigger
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

from pyspark.sql.types import StructType, StructField, DoubleType

CURRENT_TIME = datetime.now().strftime("%d-%m_%H-%M")

WEB_SALES_SCHEMA = StructType(
    WEB_SALES_SCHEMA.fields + [
        StructField("event_time", DoubleType(), True)
    ]
)

def web_sales_stream(input_path: Path):
    """
    Infinite iterator over web_sales.dat.
    Rewinds file when EOF is reached.
    """
    if not input_path.exists():
        raise FileNotFoundError(f"Input path {input_path} does not exist")
    while True:
        with input_path.open("r") as f:
            for line in f:
                record = WebSalesKafkaProducer.parse_web_sales_line(line)
                if record:
                    record["event_time"] = time.time()
                    yield record

def orchestrate(format_name: str, rate: int, duration_min: int, workload: str, optimized: bool, processing_time: str):
    bucket_name = "scenario-b"
    kafka_topic = "web_sales_topic_B"

    # 1) Recreate MinIO bucket
    print("--- Recreating MinIO bucket ---")
    delete_minio_bucket(bucket_name)
    create_minio_bucket(bucket_name)

    # 2) Start continuous Kafka producer
    print(f"--- Starting Kafka producer at {rate} records/sec ---")
    producer = WebSalesKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP, topic=kafka_topic)

    # 3) Start Spark session
    print("--- Initializing Spark Session ---")
    spark = get_spark_session(
        app_name="BenchmarkB",
        iceberg_warehouse=f"s3a://{bucket_name}/iceberg"
    )

    # 4) Choose ingestor
    if format_name == "delta":
        ingestor = DeltaIngestor(spark, settings, WEB_SALES_SCHEMA, bucket_name, optimized=optimized)
    elif format_name == "hudi":
        ingestor = HudiIngestor(spark, settings, WEB_SALES_SCHEMA, bucket_name, optimized=optimized)
    elif format_name == "iceberg":
        ingestor = IcebergIngestor(spark, settings, WEB_SALES_SCHEMA, bucket_name, optimized=optimized)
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
    )

    raw_stream = reader.load()
    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), WEB_SALES_SCHEMA).alias("data")
    ).select("data.*")

    # 6) Start ingestion + metrics
    # Use directory-based output_path; sampler writes metrics.csv inside
    write_options = ingestor.get_streaming_options()
    if workload == "insert":
        if format_name == "hudi":
            write_options["hoodie.datasource.write.operation"] = "insert"

        query = (
            parsed_stream.writeStream
            .format(ingestor.format_name)
            .options(**write_options)
            .option("checkpointLocation", ingestor.checkpoint_path)
            .trigger(processingTime=processing_time)
            .start(ingestor.table_path)
        )
    elif workload == "upsert":
        if format_name == "hudi":
            write_options["hoodie.datasource.write.operation"] = "upsert"

            query = (
                parsed_stream.writeStream
                .format("hudi")
                .options(**write_options)
                .option("checkpointLocation", ingestor.checkpoint_path)
                .trigger(processingTime=processing_time)
                .start(ingestor.table_path)
            )
        else:  # delta or iceberg
            query = (
                parsed_stream.writeStream
                .foreachBatch(ingestor.upsert_sql())
                .option("checkpointLocation", ingestor.checkpoint_path)
                .trigger(processingTime=processing_time)
                .start()
            )

    time.sleep(5)  # Give Spark a moment to start
    output_path = Path(f"data/metrics/Scenario_B/{format_name}_{optimized}_{workload}_{CURRENT_TIME}/")
    sampler = MetricsSampler(output_path=output_path, interval=1.0)
    sampler.start()
    start_time = time.time()
    print(f"--- Starting ingestion (processingTime = {processing_time}) ---")
    producer.start_continuous(
        source_iter=web_sales_stream(Path("data/raw/web_sales.dat")),
        rate_per_sec=rate,
        duration_sec=60 * duration_min
    )

    # Run for fixed duration
    time.sleep(duration_min * 60)
    producer.stop()
    # Let Spark consume & commit everything
    query.processAllAvailable()
    # Now it is SAFE to stop Spark
    query.stop()
    sampler.stop()
    end_time = time.time()

    # 7) Aggregate results
    total_records = ingestor.read_table_df().count()
    total_time = end_time - start_time
    throughput_rps = total_records / total_time
    total_bytes = ingestor.get_size_in_bytes(ingestor.table_path, "all")
    throughput_mb_s = (total_bytes / (1024 * 1024)) / total_time

    run_summary = {
        "scenario": "Scenario_B",
        "format": format_name,
        "kafka_rate_rps": rate,
        "trigger": f"processingTime={processing_time}",
        "duration_sec": total_time,
        "records_processed": total_records,
        "throughput_rps": throughput_rps,
        "throughput_mb_s": throughput_mb_s,
        "total_bytes_written": total_bytes,
        "metrics_csv": str(output_path / "metrics.csv"),
        "table_path": ingestor.table_path
    }

    # Write summary via MetricsSampler for unified file layout (summary.json)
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
    parser.add_argument("--processing-time", type=str, default="10 seconds",
                        help="Spark Structured Streaming processing time trigger interval")
    args = parser.parse_args()

    orchestrate(args.format, args.rate, args.duration, args.workload, bool(args.optimized), args.processing_time)