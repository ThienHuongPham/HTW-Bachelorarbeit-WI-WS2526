from abc import ABC, abstractmethod

from utils.minio_helper import get_minio_client
from typing import Literal

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

# Reference: 
# https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html
# https://iceberg.apache.org/docs/latest/spark-structured-streaming/
# https://docs.delta.io/delta-streaming/
# https://hudi.apache.org/docs/writing_tables_streaming_writes


class LakehouseIngestor(ABC):
    """Abstract Base Class for Benchmarking Ingestion."""
    
    def __init__(self, spark, config, schema, bucket_name, optimized: bool = False):
        self.spark = spark
        self.config = config
        self.schema = schema
        self.bucket_name = bucket_name
        self.optimized = optimized
        self.format_name = None
        self.table_path = None
        self.checkpoint_path = None

    @abstractmethod
    def initialize_table(self):
        """Prepares the table (creates empty table, drops old one)."""
        pass

    @abstractmethod
    def get_streaming_options(self):
        """Returns format-specific streaming options."""
        pass
    
    @abstractmethod
    def read_table_df(self):
        """Reads the entire table into a DataFrame."""
        pass

    def _include_object(
        self,
        object_name: str,
        object_to_measure: str
    ) -> bool:
        """
        Decides whether an object should be counted based on table format.
        """

        if object_to_measure == "all":
            return True

        # ---------- DELTA ----------
        if self.format_name == "delta":
            if object_to_measure == "data_only":
                return (
                    object_name.endswith(".parquet")
                    and "_delta_log/" not in object_name
                )
            if object_to_measure == "metadata_only":
                return "_delta_log/" in object_name

        # ---------- HUDI ----------
        if self.format_name == "hudi":
            if object_to_measure == "data_only":
                return (
                    object_name.endswith(".parquet")
                    and ".hoodie/" not in object_name
                )
            if object_to_measure == "metadata_only":
                return ".hoodie/" in object_name

        # ---------- ICEBERG ----------
        if self.format_name == "iceberg":
            if object_to_measure == "data_only":
                return object_name.endswith(".parquet") and "/metadata/" not in object_name
            if object_to_measure == "metadata_only":
                return "/metadata/" in object_name

        return False
    
    def get_size_in_bytes(
        self, 
        table_path: str, 
        object_to_measure: Literal['data_only', 'metadata_only', 'all']
    ) -> int:
        """
        Calculates the total bytes used by the table in MinIO/S3.
        """
        # Iceberg table_path could be not in s3a:// path
        if self.format_name == "iceberg" and not table_path.startswith("s3a://"):
            table_path = (
                self.spark.sql(f"DESCRIBE TABLE EXTENDED {table_path}")
                .filter("col_name = 'Location'")
                .select("data_type")
                .first()[0]
            )

        client = get_minio_client()

        # Extract bucket + prefix from s3a://bucket/path
        assert table_path.startswith("s3a://")
        path = table_path.replace("s3a://", "")
        bucket, prefix = path.split("/", 1)

        total_size = 0

        for obj in client.list_objects(bucket, prefix=prefix, recursive=True):
            if self._include_object(obj.object_name, object_to_measure):
                total_size += obj.size

        return total_size

# --- IMPLEMENTATIONS ---

class DeltaIngestor(LakehouseIngestor):
    def __init__(self, spark, config, schema, bucket_name, optimized=False):
        super().__init__(spark, config, schema, bucket_name, optimized)
        self.format_name = "delta"
        self.table_path = f"s3a://{bucket_name}/delta/web_sales"
        self.checkpoint_path = f"s3a://{bucket_name}/checkpoint/delta"

    def initialize_table(self):
        (self.spark.createDataFrame([], self.schema)
         .write.format("delta").mode("overwrite").save(self.table_path))
        
        if self.optimized:
            # https://docs.delta.io/delta-deletion-vectors/
            self.spark.sql(f"ALTER TABLE delta.`{self.table_path}` SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
    
    def read_table_df(self):
        return self.spark.read.format("delta").load(self.table_path)

    def get_streaming_options(self):
        options = {}
        if self.optimized:
            # https://delta.io/blog/delta-lake-optimize/
            options["spark.databricks.delta.optimizeWrite.enabled"] = "true"
            options["spark.databricks.delta.autoCompact.enabled"] = "true"
        return options
    
    def upsert_sql(self):
        def _upsert(batch_df, batch_id):
            view_name = f"staging_delta_{batch_id}"
            w = (
                Window
                .partitionBy("ws_item_sk", "ws_order_number")
                .orderBy(col("event_time").desc())
            )
            deduped_df = (
                batch_df
                .withColumn("rn", row_number().over(w))
                .filter(col("rn") == 1)
                .drop("rn")
            )
            deduped_df.createOrReplaceGlobalTempView(view_name)
            self.spark.sql(f"""
            MERGE INTO delta.`{self.table_path}` t
            USING global_temp.{view_name} s
            ON t.ws_item_sk = s.ws_item_sk AND t.ws_order_number = s.ws_order_number
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """)
        return _upsert

class HudiIngestor(LakehouseIngestor):
    def __init__(self, spark, config, schema, bucket_name, optimized=False):
        super().__init__(spark, config, schema, bucket_name, optimized)
        self.format_name = "hudi"
        self.table_path = f"s3a://{bucket_name}/hudi/web_sales"
        self.checkpoint_path = f"s3a://{bucket_name}/checkpoint/hudi"
        self.table_name = "hudi_web_sales"

    def initialize_table(self):
        hudi_init_opts = self.get_streaming_options()
        (self.spark.createDataFrame([], self.schema)
         .write.format("hudi")
         .options(**hudi_init_opts)
         .mode("overwrite").save(self.table_path))
        
    def read_table_df(self):
        return self.spark.read.format("hudi").load(self.table_path)

    def get_streaming_options(self):
        options = {
            "hoodie.table.name": self.table_name,
            "hoodie.datasource.write.recordkey.field": "ws_item_sk, ws_order_number",
        }
        if self.optimized:
            options["hoodie.datasource.write.table.type"] = "MERGE_ON_READ"
            options["hoodie.compact.inline"] = "true" 
            options["hoodie.compact.inline.max.delta.commits"] = "4"
            options["hoodie.parquet.small.file.limit"] = "104857600" # 100 MB
            options["hoodie.parquet.max.file.size"] = "125829120" # 120 MB
        else:
            options["hoodie.datasource.write.table.type"] = "COPY_ON_WRITE"
        return options
    
class IcebergIngestor(LakehouseIngestor):
    def __init__(self, spark, config, schema, bucket_name, optimized=False):
        super().__init__(spark, config, schema, bucket_name, optimized)
        self.format_name = "iceberg"
        self.table_path = "my_iceberg_cat.iceberg_schema.web_sales" 
        self.checkpoint_path = f"s3a://{bucket_name}/checkpoint/iceberg"

    def initialize_table(self):        
        # Iceberg tables are dropped via SQL, not just file deletion
        self.spark.sql(f"DROP TABLE IF EXISTS {self.table_path}")
        
        # Create Empty Table via DataFrameWriter
        (self.spark.createDataFrame([], self.schema)
         .writeTo(self.table_path)
         .using("iceberg")
         .create())
        
        if self.optimized:
            # https://iceberg.apache.org/docs/latest/configuration/#write-properties
            # https://estuary.dev/blog/apache-iceberg-cow-vs-mor/
            self.spark.sql(f"""
                ALTER TABLE {self.table_path} SET TBLPROPERTIES (
                    'format-version' = '2',
                    'write.delete.mode' = 'merge-on-read',
                    'write.update.mode' = 'merge-on-read',
                    'write.merge.mode'  = 'merge-on-read'
                )
            """)
        else:
            self.spark.sql(f"""
                ALTER TABLE {self.table_path} SET TBLPROPERTIES (
                    'format-version' = '2',
                    'write.delete.mode' = 'copy-on-write',
                    'write.update.mode' = 'copy-on-write',
                    'write.merge.mode'  = 'copy-on-write'
                )
            """)
    
    def read_table_df(self):
        return self.spark.read.format("iceberg").load(self.table_path)

    def get_streaming_options(self):
        options = {}
        if self.optimized:
            options["fanout-enabled"] = "true"
            options["write.distribution-mode"] = "none"

        return options

    def upsert_sql(self):
        def _upsert(batch_df, batch_id):
            view_name = f"staging_iceberg_{batch_id}"
            w = (
                Window
                .partitionBy("ws_item_sk", "ws_order_number")
                .orderBy(col("event_time").desc())
            )
            deduped_df = (
                batch_df
                .withColumn("rn", row_number().over(w))
                .filter(col("rn") == 1)
                .drop("rn")
            )
            deduped_df.createOrReplaceGlobalTempView(view_name)
            self.spark.sql(f"""
            MERGE INTO {self.table_path} t
            USING global_temp.{view_name} s
            ON t.ws_item_sk = s.ws_item_sk AND t.ws_order_number = s.ws_order_number
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """)
        return _upsert