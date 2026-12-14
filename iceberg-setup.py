
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, count, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, LongType

# ============================================================
# PILIH MODE DI SINI (hanya baris ini yang perlu Anda ubah)
#   "raw"       -> Langkah 8-11  : JSON mentah dari Kafka
#   "parsed"    -> Langkah 12-15 : JSON jadi 5 kolom (juga untuk W301-W302)
#   "tumbling"  -> Langkah 17    : tumbling window 5 menit
#   "sliding"   -> Langkah 18    : sliding window 5 menit, geser 2 menit
#   "watermark" -> Langkah 19    : sliding window + watermark 2 menit
#   "iceberg"   -> Langkah 21-26 : simpan ke Iceberg + MinIO (FINAL)
# ============================================================
MODE = "iceberg"

CHECKPOINTS = {
    "raw": "kafka_raw_console",
    "parsed": "kafka_parsed_console",
    "tumbling": "window_tumbling",
    "sliding": "window_sliding",
    "watermark": "window_watermark",
    "iceberg": "kafka_iceberg_raw",
}
checkpoint = "/home/iceberg/lab/checkpoints/" + CHECKPOINTS[MODE]

spark = (
    SparkSession.builder
    .appName("Praktikum Kafka ke Iceberg")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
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
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "2")

# Tabel Iceberg hanya dibuat pada mode "iceberg"
if MODE == "iceberg":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.streaming")
    spark.sql("""
    CREATE TABLE IF NOT EXISTS demo.streaming.transactions (
        transaction_id STRING,
        event_time TIMESTAMP,
        amount BIGINT,
        category STRING,
        payment_method STRING
    ) USING iceberg
    """)
    print("[OK] Tabel demo.streaming.transactions siap", flush=True)

kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "latest")
    .load()
)

schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("amount", LongType(), True),
    StructField("category", StringType(), True),
    StructField("payment_method", StringType(), True),
])

transactions_df = (
    kafka_df
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .filter(col("transaction_id").isNotNull() & col("amount").isNotNull()
            & col("category").isNotNull() & col("event_time").isNotNull())
    .withColumn("event_time", to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ssX"))
    .filter(col("event_time").isNotNull())
    .select("transaction_id", "event_time", "amount", "category", "payment_method")
)


def agregasi(df, durasi, geser=None):
    w = window(col("event_time"), durasi, geser) if geser else window(col("event_time"), durasi)
    return (
        df.groupBy(w, col("category"))
        .agg(count("*").alias("jumlah_transaksi"),
             spark_sum("amount").alias("total_amount"))
        .selectExpr("window.start AS window_start", "window.end AS window_end",
                    "category", "jumlah_transaksi", "total_amount")
    )


if MODE == "raw":
    query = (
        kafka_df.selectExpr("CAST(value AS STRING) AS pesan")
        .writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint)
        .start()
    )

elif MODE == "parsed":
    query = (
        transactions_df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint)
        .start()
    )

elif MODE in ("tumbling", "sliding", "watermark"):
    if MODE == "tumbling":
        hasil = agregasi(transactions_df, "5 minutes")
    elif MODE == "sliding":
        hasil = agregasi(transactions_df, "5 minutes", "2 minutes")
    else:
        hasil = agregasi(
            transactions_df.withWatermark("event_time", "2 minutes"),
            "5 minutes", "2 minutes")
    query = (
        hasil.writeStream
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint)
        .start()
    )

elif MODE == "iceberg":
    query = (
        transactions_df.writeStream
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime="30 seconds")
        .toTable("demo.streaming.transactions")
    )
    print("[OK] Kafka -> Iceberg streaming aktif", flush=True)

else:
    raise ValueError("MODE tidak dikenal: " + MODE)

print("Spark siap membaca pesan Kafka (MODE=" + MODE + ")", flush=True)
query.awaitTermination()
