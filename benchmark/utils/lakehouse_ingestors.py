from abc import ABC, abstractmethod
from utils.minio_helper import get_minio_client
from typing import Literal

# Reference: 
# https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html
# https://iceberg.apache.org/docs/latest/spark-structured-streaming/
# https://docs.delta.io/delta-streaming/
# https://hudi.apache.org/docs/writing_tables_streaming_writes


class LakehouseIngestor(ABC):
    """Abstract Base Class for Benchmarking Ingestion."""
    
    def __init__(self, spark, config, schema, bucket_name):
        self.spark = spark
        self.config = config
        self.schema = schema
        self.bucket_name = bucket_name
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
    def __init__(self, spark, config, schema, bucket_name):
        super().__init__(spark, config, schema, bucket_name)
        self.format_name = "delta"
        self.table_path = f"s3a://{bucket_name}/delta/web_sales"
        self.checkpoint_path = f"s3a://{bucket_name}/checkpoint/delta"

    def initialize_table(self):
        (self.spark.createDataFrame([], self.schema)
         .write.format("delta").mode("overwrite").save(self.table_path))
    
    def read_table_df(self):
        return self.spark.read.format("delta").load(self.table_path)

    def get_streaming_options(self):
        return {
            # "mergeSchema": "true",
            # "spark.databricks.delta.optimizeWrite.enabled": "false",
            # "spark.databricks.delta.autoCompact.enabled": "false"
        }

class HudiIngestor(LakehouseIngestor):
    def __init__(self, spark, config, schema, bucket_name):
        super().__init__(spark, config, schema, bucket_name)
        self.format_name = "hudi"
        self.table_path = f"s3a://{bucket_name}/hudi/web_sales"
        self.checkpoint_path = f"s3a://{bucket_name}/checkpoint/hudi"
        self.table_name = "hudi_web_sales"

    def initialize_table(self):
        hudi_init_opts = self.get_writer_options()
        (self.spark.createDataFrame([], self.schema)
         .write.format("hudi")
         .options(**hudi_init_opts)
         .mode("overwrite").save(self.table_path))
        
    def read_table_df(self):
        return self.spark.read.format("hudi").load(self.table_path)

    def get_writer_options(self):
        return {
            "hoodie.table.name": self.table_name,
            "hoodie.datasource.write.recordkey.field": "ws_item_sk",
            "hoodie.datasource.write.operation": "insert",
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE"
        }
    
    def get_streaming_options(self):
        return {
            "hoodie.table.name": self.table_name,
            "hoodie.datasource.write.recordkey.field": "ws_item_sk",
            "hoodie.datasource.write.operation": "insert",
        }
    
class IcebergIngestor(LakehouseIngestor):
    def __init__(self, spark, config, schema, bucket_name):
        super().__init__(spark, config, schema, bucket_name)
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
    
    def read_table_df(self):
        return self.spark.read.format("iceberg").load(self.table_path)

    def get_streaming_options(self):
        return {
            # "fanout-enabled": "true",
            # "write.distribution-mode": "none"
        }