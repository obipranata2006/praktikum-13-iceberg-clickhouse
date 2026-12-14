from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Inspect Iceberg Table")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.demo.type", "rest")
    .config("spark.sql.catalog.demo.uri", "http://rest:8181")
    .config("spark.sql.catalog.demo.warehouse", "s3://warehouse/")
    .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.demo.s3.path-style-access", "true")
    .config("spark.sql.catalog.demo.s3.access-key-id", "labadmin")
    .config("spark.sql.catalog.demo.s3.secret-access-key", "GANTI_PASSWORD_MINIO")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")

try:
    df = spark.table("demo.streaming.transactions")
    print("ICEBERG_COUNT:", df.count())
    df.printSchema()
    df.filter(df.transaction_id.startswith("LAB")).show(20, False)
finally:
    spark.stop()