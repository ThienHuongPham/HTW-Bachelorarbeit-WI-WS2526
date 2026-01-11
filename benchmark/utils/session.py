import pyspark
from minio import Minio

# --- INFRASTRUCTURE CONFIG ---
MINIO_ENDPOINT = "localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"

# --- SPARK DEPENDENCIES ---
HADOOP_VERSION = "3.3.1"
SPARK_VERSION = "3.5"
SCALA_VERSION = "2.12" 
HUDI_VERSION = "1.0.2"
DELTA_VERSION = "3.3.2"
ICEBERG_VERSION = "1.9.1"
# https://mvnrepository.com/artifact/org.apache.hadoop/hadoop-aws/3.4.2
HADOOP_AWS_JAR_PATH = f"org.apache.hadoop:hadoop-aws:{HADOOP_VERSION}" # to talk to s3
# https://mvnrepository.com/artifact/io.delta/delta-spark_2.12/3.3.2
DELTA_JAR_PATH = f"io.delta:delta-spark_{SCALA_VERSION}:{DELTA_VERSION}"
# https://mvnrepository.com/artifact/org.apache.hudi/hudi-spark3.5-bundle_2.12/1.0.2
HUDI_JAR_PATH = f"org.apache.hudi:hudi-spark{SPARK_VERSION}-bundle_{SCALA_VERSION}:{HUDI_VERSION}"
# https://mvnrepository.com/artifact/org.apache.iceberg/iceberg-spark-runtime-3.5_2.12/1.9.1
ICEBERG_JAR_PATH = f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_VERSION}_{SCALA_VERSION}:{ICEBERG_VERSION}"


def create_minio_bucket(bucket_name: str):
    """
    Creates the specified bucket in MinIO if it does not already exist.
    """
    client = Minio(
        MINIO_ENDPOINT,
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        secure=False
    )
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f"Created MinIO bucket: {bucket_name}")
    else:
        print(f"MinIO bucket already exists: {bucket_name}")


def delete_minio_bucket(bucket_name: str):
    """
    Deletes the specified bucket in MinIO along with all its objects.
    """
    client = Minio(
        MINIO_ENDPOINT,
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        secure=False
    )
    if client.bucket_exists(bucket_name):
        objects = client.list_objects(bucket_name, recursive=True)
        for obj in objects:
            client.remove_object(bucket_name, obj.object_name)
        client.remove_bucket(bucket_name)
        print(f"Deleted MinIO bucket and all its contents: {bucket_name}")
    else:
        print(f"MinIO bucket does not exist: {bucket_name}")


def get_spark_session(
    app_name:str,
    iceberg_warehouse: str
) -> pyspark.sql.SparkSession:
    """
    Initializes Spark with support for Delta, Hudi, and Iceberg.
    """    
    return (
        pyspark.sql.SparkSession.builder
        .appName(app_name)
        # 1. Load Dependencies
        .config("spark.jars.packages", f"{HADOOP_AWS_JAR_PATH},{DELTA_JAR_PATH},{HUDI_JAR_PATH},{ICEBERG_JAR_PATH}") 
        # 2. S3/MinIO Connection
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) # https://blog.min.io/streaming-data-lakes-hudi-minio/
        .config("spark.hadoop.fs.s3a.access.key", ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # 3. Serializers (Required for Hudi)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") # https://hudi.apache.org/docs/quick-start-guide/
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        # 4. Extensions (All 3 loaded)
        .config("spark.sql.extensions", 
                "org.apache.spark.sql.hudi.HoodieSparkSessionExtension,"
                "io.delta.sql.DeltaSparkSessionExtension,"
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # 5. Catalog Configs (Iceberg requires a named catalog)
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.catalog.my_iceberg_cat", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.my_iceberg_cat.type", "hadoop")
        .config("spark.sql.catalog.my_iceberg_cat.warehouse", iceberg_warehouse)
        
        .getOrCreate()
    )