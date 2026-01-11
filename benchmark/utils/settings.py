from dataclasses import dataclass

@dataclass
class Settings:
    # --- CONFIG ---
    KAFKA_BOOTSTRAP: str = "localhost:9092"
    MINIO_ENDPOINT: str= "localhost:9000"
    ACCESS_KEY: str = "minioadmin"
    SECRET_KEY: str = "minioadmin"

    # --- SPARK DEPENDENCIES ---
    HADOOP_VERSION: str = "3.3.1"
    SPARK_VERSION: str = "3.5"
    SCALA_VERSION: str = "2.12" 
    HUDI_VERSION: str = "1.0.2"
    DELTA_VERSION: str = "3.3.2"
    ICEBERG_VERSION: str = "1.9.1"
    # https://mvnrepository.com/artifact/org.apache.hadoop/hadoop-aws/3.4.2
    HADOOP_AWS_JAR_PATH: str = f"org.apache.hadoop:hadoop-aws:{HADOOP_VERSION}" # to talk to s3
    # https://mvnrepository.com/artifact/io.delta/delta-spark_2.12/3.3.2
    DELTA_JAR_PATH: str = f"io.delta:delta-spark_{SCALA_VERSION}:{DELTA_VERSION}"
    # https://mvnrepository.com/artifact/org.apache.hudi/hudi-spark3.5-bundle_2.12/1.0.2
    HUDI_JAR_PATH: str = f"org.apache.hudi:hudi-spark{SPARK_VERSION}-bundle_{SCALA_VERSION}:{HUDI_VERSION}"
    # https://mvnrepository.com/artifact/org.apache.iceberg/iceberg-spark-runtime-3.5_2.12/1.9.1
    ICEBERG_JAR_PATH: str = f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_VERSION}_{SCALA_VERSION}:{ICEBERG_VERSION}"
    # https://mvnrepository.com/artifact/org.apache.spark/spark-sql-kafka-0-10_2.12/3.5.0
    SPARK_KAFKA_JAR_PATH: str = f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{SPARK_VERSION}.0" # to read from Kafka

settings = Settings()
