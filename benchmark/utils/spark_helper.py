import pyspark
from utils.settings import settings

def get_spark_session(
    app_name:str,
    iceberg_warehouse: str
) -> pyspark.sql.SparkSession:
    """
    Initializes Spark with support for Delta, Hudi, and Iceberg.
    """    
    return (
        pyspark.sql.SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        # 1. Load Dependencies
        .config("spark.jars.packages", 
                f"{settings.HADOOP_AWS_JAR_PATH},"
                f"{settings.DELTA_JAR_PATH},"
                f"{settings.HUDI_JAR_PATH},"
                f"{settings.ICEBERG_JAR_PATH},"
                f"{settings.SPARK_KAFKA_JAR_PATH}") 
        # 2. S3/MinIO Connection
        .config("spark.hadoop.fs.s3a.endpoint", settings.MINIO_ENDPOINT) # https://blog.min.io/streaming-data-lakes-hudi-minio/
        .config("spark.hadoop.fs.s3a.access.key", settings.ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", settings.SECRET_KEY)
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