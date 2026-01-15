########################################################################
# Benchmark Scenario A: Calibration Test
########################################################################
# Kafka: 
#       + Topic is preloaded with a fixed backlog
#       + No new records are produced during ingestion
# Spark Structured Streaming
#       + Uses Trigger.AvailableNow to process data as fast as possible
#       + Terminates automatically once Kafka is empty
# This scenario doesn't measure streaming behavior but
# establishes the maximum ingestion capacity of the system, which is 
# then used to select appropriate workload for next scenarios
########################################################################

import argparse
import time
from pathlib import Path

from pyspark.sql.functions import from_json, col
from datetime import datetime

from utils.settings import settings
from utils.minio_helper import create_minio_bucket
from utils.spark_helper import get_spark_session
from utils.lakehouse_ingestors import DeltaIngestor, HudiIngestor, IcebergIngestor
from utils.metrics_sampler import MetricsSampler
from utils.kafka_producer import WebSalesKafkaProducer
from tpcds.data_utils import WEB_SALES_SCHEMA, generate_tpcds_data

CURRENT_TIME = datetime.now().strftime("%d-%m_%H-%M")

def orchestrate(format_name: str, count: int, scale: int):
    bucket_name = "scenario-a"
    kafka_topic = "web_sales_topic_A"

    # 1) Ensure bucket exists
    print("--- Ensuring MinIO bucket ---")
    create_minio_bucket(bucket_name)

    # 2) Ensure web_sales raw file exists or generate it
    print("--- Ensuring TPC-DS raw data ---")
    generate_tpcds_data(table="web_sales", scale=scale)

    # 3) Preload Kafka with N records
    print(f"--- Preloading Kafka with {count} records ---")
    producer = WebSalesKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP, topic=kafka_topic)
    producer.produce_from_file(input_path=Path("data/raw/web_sales.dat"), count=count)

    # 4) Start Spark
    print("--- Initializing Spark Session ---")
    spark = get_spark_session(
        app_name="BenchmarkA",
        iceberg_warehouse=f"s3a://{bucket_name}/iceberg"
    )

    # 5) Choose ingestor and initialize empty table
    if format_name == "delta":
        ingestor = DeltaIngestor(spark, settings, WEB_SALES_SCHEMA, bucket_name)
    elif format_name == "hudi":
        ingestor = HudiIngestor(spark, settings, WEB_SALES_SCHEMA, bucket_name)
    elif format_name == "iceberg":
        ingestor = IcebergIngestor(spark, settings, WEB_SALES_SCHEMA, bucket_name)
    else:
        raise ValueError("format must be one of: delta, hudi, iceberg")

    print("--- Initializing empty target table ---")
    ingestor.initialize_table()

    # 6) Read Kafka stream and parse JSON
    print(f"--- Connect to Kafka {kafka_topic} ---")
    reader = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
    )
    raw_stream = reader.load()
    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), WEB_SALES_SCHEMA).alias("data")
    ).select("data.*")

    # 7) Run ingestion with metrics sampling
    print("--- Starting ingestion (Trigger.AvailableNow) ---")
    output_path=Path(f"data/metrics/Scenario_A/{CURRENT_TIME}_{format_name}/")
    sampler = MetricsSampler(output_path=output_path, interval=1.0)
    sampler.start()
    start_time = time.time()
    print(f"--- STARTING STRESS TEST: {ingestor.format_name.upper()} ---")
    query = (
        parsed_stream.writeStream
        .format(ingestor.format_name)
        .options(**ingestor.get_streaming_options())
        .option("checkpointLocation", ingestor.checkpoint_path)
        .trigger(availableNow=True) # Process all Kafka data then stop
        .start(ingestor.table_path)
    )
    error_msg = None
    try:
        query.awaitTermination()
    except Exception as e:
        error_msg = str(e)

    sampler.stop()
    end_time = time.time()

    # 8) Report metrics
    total_records = ingestor.read_table_df().count()
    total_time = end_time - start_time
    throughput_rps = total_records / total_time if total_time > 0 else float('nan')
    total_bytes = ingestor.get_size_in_bytes(ingestor.table_path, "all")
    throughput_mb_s = (total_bytes / (1024*1024)) / total_time if total_time > 0 else float('nan')

    sampler.write_run_summary(
        summary={
            "scenario": "Scenario_A",
            "format": format_name,
            "start_time": datetime.fromtimestamp(start_time).isoformat(),
            "end_time": datetime.fromtimestamp(end_time).isoformat(),
            "duration_sec": total_time,
            "records_processed": total_records,
            "throughput_rps": throughput_rps,
            "throughput_mb_s": throughput_mb_s,
            "total_bytes_written": total_bytes,
            "error": error_msg,
            "table_path": ingestor.table_path,
        }
    )

    print("\n" + "="*30)
    print(f"BENCHMARK COMPLETE: {format_name.upper()}")
    print(f"Total Records: {total_records}")
    print(f"Total Duration: {total_time:.2f} seconds")
    print(f"Ingestion Throughput (records/sec): {throughput_rps:.2f}")
    print(f"Ingestion Throughput (MB/sec): {throughput_mb_s:.2f}")
    if error_msg:
        print(f"Error encountered during ingestion: {error_msg}")
    print("="*30 + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Scenario A")
    parser.add_argument("--format", type=str, required=True, choices=["delta", "hudi", "iceberg"]) 
    parser.add_argument("--count", type=int, default=1_000_000, help="Records to preload into Kafka")
    parser.add_argument("--scale", type=int, default=10, help="TPC-DS scale for generation if raw missing")
    args = parser.parse_args()

    orchestrate(args.format, args.count, args.scale)
