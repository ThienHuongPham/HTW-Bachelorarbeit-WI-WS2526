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
from utils.minio_helper import create_minio_bucket, delete_minio_bucket
from utils.spark_helper import get_spark_session
from utils.lakehouse_ingestors import DeltaIngestor, HudiIngestor, IcebergIngestor
from utils.metrics_sampler import MetricsSampler
from utils.kafka_producer import WebSalesKafkaProducer
from tpcds.data_utils import WEB_SALES_SCHEMA, generate_tpcds_data

from pyspark.sql.types import StructType, StructField, TimestampType

CURRENT_TIME = datetime.now().strftime("%d-%m_%H-%M")
PAYLOAD_SCHEMA = WEB_SALES_SCHEMA
TABLE_SCHEMA = StructType(
    PAYLOAD_SCHEMA.fields + [
        StructField("event_time", TimestampType(), True)
    ]
)

def build_available_now_query(
    parsed_stream,
    ingestor,
    workload: str,
):
    """
    Builds and returns a Spark Structured Streaming query
    using Trigger.AvailableNow for insert or upsert workloads
    across Delta, Iceberg, and Hudi.
    """
    write_options = ingestor.get_streaming_options()
    format_name = ingestor.format_name

    if workload == "insert":
        print(f"--- INSERT workload ({format_name}) ---")
        if format_name == "hudi":
            write_options["hoodie.datasource.write.operation"] = "bulk_insert"
        query = (
            parsed_stream.writeStream
            .format(format_name)
            .options(**write_options)
            .option("checkpointLocation", ingestor.checkpoint_path)
            .trigger(availableNow=True)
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
                .trigger(availableNow=True)
                .start(ingestor.table_path)
            )
        else:  # Delta or Iceberg
            query = (
                parsed_stream.writeStream
                .foreachBatch(ingestor.upsert_sql())
                .option("checkpointLocation", ingestor.checkpoint_path)
                .trigger(availableNow=True)
                .start()
            )
    else:
        raise ValueError(f"Unknown workload: {workload}")
    return query

def orchestrate(format_name: str, count: int, scale: int, workload: str, optimized: bool):
    bucket_name = "scenario-a"
    kafka_topic = "web_sales_topic_A"

    # 1) Recreate MinIO bucket
    print("--- Recreating MinIO bucket ---")
    delete_minio_bucket(bucket_name)
    create_minio_bucket(bucket_name)

    # 2) Ensure web_sales raw file exists or generate it
    # print("--- Ensuring TPC-DS raw data ---")
    # generate_tpcds_data(table="web_sales", scale=scale)

    # 3) Preload Kafka with N records
    # print(f"--- Preloading Kafka with {count} records ---")
    # producer = WebSalesKafkaProducer(bootstrap_servers=settings.KAFKA_BOOTSTRAP, topic=kafka_topic)
    # producer.produce_from_file(input_path=Path("data/raw/web_sales.dat"), count=count)

    # 4) Start Spark
    print("--- Initializing Spark Session ---")
    spark = get_spark_session(
        app_name="BenchmarkA",
        iceberg_warehouse=f"s3a://{bucket_name}/iceberg"
    )

    # 5) Choose ingestor and initialize empty table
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
        from_json(col("value").cast("string"), PAYLOAD_SCHEMA).alias("data"),
        col("timestamp").alias("event_time")
    ).select("data.*", "event_time")

    # 7) Run ingestion with metrics sampling
    print("--- Starting ingestion (Trigger.AvailableNow) ---")
    output_path=Path(f"data/metrics/Scenario_A/{format_name}_{optimized}_{workload}_{CURRENT_TIME}/")
    query = build_available_now_query(
        parsed_stream=parsed_stream,
        ingestor=ingestor,
        workload=workload,
    )
    error_msg = None
    print(f"--- STARTING STRESS TEST: {ingestor.format_name.upper()} ---")
    sampler = MetricsSampler(output_path=output_path, interval=1.0, ingestor=ingestor)
    sampler.start()
    start_time = time.time()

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
    parser.add_argument("--scale", type=int, default=5, help="TPC-DS scale for generation if raw missing")
    parser.add_argument("--workload", type=str, default="insert", choices=["insert", "upsert"])
    parser.add_argument("--optimized", type=int, default=0, choices=[0, 1],
                        help="0 = out-of-the-box, 1 = tuned/MOR")
    args = parser.parse_args()

    orchestrate(args.format, args.count, args.scale, args.workload, bool(args.optimized))
