"""Praktikum: ringkasan batch dari tabel Iceberg transaksi."""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Praktikum Iceberg Summary")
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

# Verifikasi bahwa tabel sumber memang sudah ada dan dapat dibaca.
print("[CEK] Jumlah data transaksi mentah:")
spark.sql("SELECT COUNT(*) AS total_raw FROM demo.streaming.transactions").show()

# Membuat target summary (skema eksplisit).
spark.sql("""
CREATE TABLE IF NOT EXISTS demo.streaming.transactions_summary (
    category STRING,
    total_transactions BIGINT,
    total_amount BIGINT
) USING iceberg
""")

# Snapshot summary baru dari keseluruhan transaksi yang telah committed.
spark.sql("""
INSERT OVERWRITE demo.streaming.transactions_summary
SELECT category,
       COUNT(*) AS total_transactions,
       SUM(amount) AS total_amount
FROM demo.streaming.transactions
GROUP BY category
""")

print("[OK] Summary terbaru tersimpan dalam tabel Iceberg:")
spark.sql("""
SELECT category, total_transactions, total_amount
FROM demo.streaming.transactions_summary
ORDER BY category
""").show(truncate=False)

print("[CEK] Snapshot terakhir tabel summary:")
spark.sql("""
SELECT committed_at, operation, snapshot_id
FROM demo.streaming.transactions_summary.snapshots
ORDER BY committed_at DESC
LIMIT 5
""").show(truncate=False)

spark.stop()