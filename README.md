# Praktikum 13: Integrasi Apache Iceberg dengan ClickHouse

**Mata kuliah:** Analitik dan Skalabilitas Data
**Nama:** I Made Obi Pranata
**NIM:** 42430003
**Perangkat:** MacBook (Apple Silicon M4), Docker Desktop, VS Code, Terminal macOS

Praktikum ini melanjutkan pipeline sebelumnya (Kafka, Spark Structured Streaming, Apache Iceberg, MinIO) dengan menambahkan **ClickHouse sebagai serving layer** untuk query analitik. Data dari tabel Iceberg dipindahkan ke ClickHouse oleh program Python (PySpark) secara batch.

---

## Daftar Isi

1. [Tujuan](#1-tujuan)
2. [Arsitektur](#2-arsitektur)
3. [Alat dan Versi](#3-alat-dan-versi)
4. [Struktur Repositori](#4-struktur-repositori)
5. [Cara Menjalankan](#5-cara-menjalankan)
6. [Langkah Kerja dan Bukti](#6-langkah-kerja-dan-bukti)
7. [Hasil dan Pembahasan](#7-hasil-dan-pembahasan)
8. [Kendala dan Penyelesaian](#8-kendala-dan-penyelesaian)
9. [Jawaban Pertanyaan Refleksi](#9-jawaban-pertanyaan-refleksi)
10. [Kesimpulan](#10-kesimpulan)
11. [Catatan Keamanan](#11-catatan-keamanan)
12. [Daftar Pustaka](#12-daftar-pustaka)

---

## 1. Tujuan

- Menjelaskan fungsi setiap komponen pipeline dan hubungan antarkomponen.
- Menambahkan ClickHouse ke Docker Compose tanpa menghapus data lama.
- Membaca tabel Iceberg dan mengirim data secara batch ke ClickHouse dengan Python.
- Memvalidasi jumlah baris, total nominal, dan keunikan ID, lalu menjalankan query OLAP.
- Mengamati data parts, partition pruning, dan performa query.
- Menguji pembaruan serving layer dengan event baru.

## 2. Arsitektur

```
Producer -> Kafka (topic: transactions)
                |
                v
     Spark Structured Streaming (iceberg-setup.py)   [micro-batch 30 detik]
                |
                v
     Iceberg: demo.streaming.transactions
     REST Catalog + MinIO (bucket: warehouse)
                |
                v
     PySpark batch loader (iceberg-to-clickhouse.py) [BARU]
                |
                v
     ClickHouse: analytics.transactions
                |
                v
     SQL analytics
```

Kafka ke Iceberg bersifat streaming micro-batch. Iceberg ke ClickHouse bersifat **batch dan manual**: data di ClickHouse tidak berubah otomatis, loader harus dijalankan ulang.

| Komponen | Alamat dalam Docker | Alamat laptop |
|---|---|---|
| Kafka | kafka:9092 | localhost:19092 |
| Kafka UI | kafka-ui:8080 | localhost:8088 |
| MinIO API | minio:9000 | localhost:9000 |
| MinIO Console | minio:9001 | localhost:9001 |
| REST Catalog | rest:8181 | localhost:8181 |
| ClickHouse HTTP | clickhouse:8123 | localhost:8123 |
| ClickHouse native | clickhouse:9000 | localhost:19000 |

## 3. Alat dan Versi

| Komponen | Versi / Keterangan |
|---|---|
| Perangkat | MacBook Apple Silicon M4 (container berarsitektur aarch64) |
| Docker image Kafka | apache/kafka:4.1.1 |
| Kafka UI | ghcr.io/kafbat/kafka-ui:latest (v1.5.1) |
| MinIO | chainguard/minio:latest |
| Iceberg REST Catalog | tabulario/iceberg-rest:1.6.0 |
| Spark + Iceberg | tabulario/spark-iceberg:latest, **Spark 3.5.5**, Scala 2.12.18, Python 3.10.16, OpenJDK 17.0.14 |
| Konektor Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` (via `--packages`) |
| ClickHouse | clickhouse/clickhouse-server:25.8, server **25.8.33.6** |
| Python client | clickhouse-connect **1.14.0** |

## 4. Struktur Repositori

```
.
├── README.md
├── .gitignore
├── docker-compose.yml          # 6 service lama + ClickHouse
├── iceberg-setup.py            # writer Kafka -> Iceberg (salinan streaming_iceberg.py)
├── streaming-aggregation.py    # salinan iceberg_summary.py (batch, tidak dijalankan)
├── inspect-iceberg.py          # pemeriksaan tabel Iceberg (read-only)
├── iceberg-to-clickhouse.py    # loader Iceberg -> ClickHouse
└── screenshots/                # bukti pelaksanaan 01-28
```

Catatan penamaan: file praktikum sebelumnya bernama `streaming_iceberg.py` dan `iceberg_summary.py`. Keduanya disalin menjadi `iceberg-setup.py` dan `streaming-aggregation.py` agar sesuai penamaan modul. File asli tetap dipertahankan.

## 5. Cara Menjalankan

> Ganti `<PASSWORD_LAB>` dengan password ClickHouse lokal yang Anda tetapkan di `docker-compose.yml`. Jangan mengunggah password asli ke repositori publik.

**1. Nyalakan infrastruktur (tanpa menghapus volume)**
```bash
docker compose config --quiet
docker compose up -d
docker compose ps -a
```

**2. Jalankan writer streaming (Terminal A, biarkan berjalan)**
```bash
docker compose exec -e TZ=UTC spark spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /home/iceberg/lab/iceberg-setup.py
```
Tunggu tiga baris `[OK]` (tabel siap, streaming aktif, Spark siap membaca Kafka).

**3. Kirim event uji (Terminal B)**
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic transactions
```
```json
{"transaction_id":"LAB001","event_time":"2026-12-13T10:00:00Z","amount":250000,"category":"Electronics","payment_method":"QRIS"}
{"transaction_id":"LAB002","event_time":"2026-12-13T10:00:05Z","amount":150000,"category":"Fashion","payment_method":"Cash"}
{"transaction_id":"LAB003","event_time":"2026-12-13T10:00:10Z","amount":350000,"category":"Electronics","payment_method":"Transfer"}
```

**4. Periksa tabel Iceberg**
```bash
docker compose exec -e TZ=UTC spark spark-submit /home/iceberg/lab/inspect-iceberg.py
```

**5. Siapkan ClickHouse dan library**
```bash
docker compose up -d clickhouse
docker compose exec clickhouse clickhouse-client --user labadmin --password <PASSWORD_LAB>
```
```sql
CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.transactions
(
    transaction_id String,
    event_time DateTime64(6, 'UTC'),
    amount Int64,
    category LowCardinality(Nullable(String)),
    payment_method LowCardinality(Nullable(String))
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, transaction_id);
```
```bash
docker compose exec spark python3 -m pip install clickhouse-connect
```

**6. Jalankan loader**
```bash
# Mode pemeriksaan (tidak mengubah data)
docker compose exec -e TZ=UTC spark spark-submit /home/iceberg/lab/iceberg-to-clickhouse.py

# Full refresh (TRUNCATE lalu insert batch 1.000 baris, lalu validasi)
docker compose exec -e TZ=UTC spark spark-submit /home/iceberg/lab/iceberg-to-clickhouse.py --refresh
```

Hentikan layanan sementara dengan `docker compose stop`. **Jangan** memakai `docker compose down -v` karena menghapus volume.

## 6. Langkah Kerja dan Bukti

### Tahap A: Mengaktifkan pipeline lama (Bab 3)

| Langkah | Kegiatan | Bukti |
|---|---|---|
| 1 | Membuka folder project, memeriksa Docker, `docker compose up -d` | ![01](screenshots/01_langkah1_compose-ps.png) |
| 2 | Memeriksa topic Kafka (3 partisi) dan bucket MinIO `warehouse` | ![02](screenshots/02_langkah2_kafka-topic.png) ![03](screenshots/03_langkah2_minio-bucket.png) |
| 3 | Memeriksa versi Spark/Scala/Python; JAR Kafka tidak ada di image | ![04](screenshots/04_langkah3_versi-spark.png) |
| 4 | Menjalankan writer streaming dengan `--packages` | ![05](screenshots/05_langkah4_writer-ok.png) |
| 5 | Mengirim LAB001-LAB003, memeriksa Kafka UI dan Iceberg (`ICEBERG_COUNT: 10`) | ![06](screenshots/06_langkah5_kafka-messages.png) ![07](screenshots/07_langkah5_inspect-iceberg.png) ![08](screenshots/08_langkah5_minio-data-metadata.png) |

Temuan: Spark 3.5.5, Scala 2.12.18, Python 3.10.16. Pesan Kafka LAB001-LAB003 berada di partition 1, offset 7-9. Karena tabel sudah berisi data praktikum sebelumnya (T204-T210), jumlah baris Iceberg adalah 10, bukan 3.

### Tahap B: Menambahkan ClickHouse (Bab 4-5)

| Langkah | Kegiatan | Bukti |
|---|---|---|
| 6-8 | Menambah service dan volume ClickHouse, validasi compose, `up -d clickhouse` | ![09](screenshots/09_langkah8_clickhouse-ps.png) |
| 9 | Masuk SQL client, `SELECT 1`, versi 25.8.33.6, database `analytics` ada | ![10](screenshots/10_langkah9_select-version-databases.png) |
| 10 | Membuat tabel `analytics.transactions` (MergeTree, 5 kolom, count 0) | ![11](screenshots/11_langkah10_describe-count.png) |

### Tahap C: Loader Iceberg ke ClickHouse (Bab 6-9)

| Langkah | Kegiatan | Bukti |
|---|---|---|
| 11 | Memasang `clickhouse-connect` 1.14.0 di container Spark | ![12](screenshots/12_langkah11_clickhouse-connect.png) |
| 12-19 | Menulis loader 6 blok, `py_compile` tanpa error | ![13](screenshots/13_langkah12_loader-pycompile.png) |
| 20 | Mode pemeriksaan (`CHECK ONLY`) | ![14](screenshots/14_langkah20_loader-check.png) |
| 21 | Full refresh, `VALIDATION: SUCCESS` | ![15](screenshots/15_langkah21_loader-refresh.png) |

Hasil refresh pertama: sumber 10 baris, target 10 baris, total nominal 3.250.000 di kedua sisi, 10 ID unik, `LOADING_TIME` 0,36 detik, `THROUGHPUT` 27,75 rows/s.

### Tahap D: Analisis dan observasi (Bab 10-12)

| Langkah | Kegiatan | Bukti |
|---|---|---|
| 22 | Sampel data dan ID unik | ![16](screenshots/16_langkah22_select-count.png) |
| 23 | KPI transaksi | ![17](screenshots/17_langkah23_kpi.png) |
| 24 | Analisis kategori | ![18](screenshots/18_langkah24_kategori.png) |
| 25 | Metode pembayaran | ![19](screenshots/19_langkah25_pembayaran.png) |
| 26 | Tren waktu (harian dan per jam) | ![20](screenshots/20_langkah26_tren-waktu.png) |
| 27 | Active parts (`system.parts`) | ![21](screenshots/21_langkah27_system-parts.png) |
| 28 | Execution plan (`EXPLAIN indexes = 1`) | ![22](screenshots/22_langkah28_explain.png) |
| 29 | Benchmark | ![23](screenshots/23_langkah29_benchmark.png) |
| 30 | Uji data baru end-to-end (LAB004) | ![24](screenshots/24_langkah30_count-sebelum.png) ![25](screenshots/25_langkah30_loader-tanpa-refresh.png) ![26](screenshots/26_langkah30_loader-refresh.png) ![27](screenshots/27_langkah30_bukti-id-baru.png) |
| 31 | Pemeriksaan kualitas data | ![28](screenshots/28_langkah31_kualitas-data.png) |

## 7. Hasil dan Pembahasan

### 7.1 Validasi sumber dan target (refresh pertama)

| Metrik | Iceberg | ClickHouse | Status |
|---|---|---|---|
| Jumlah baris | 10 | 10 | Sama |
| Jumlah ID unik | 10 | 10 | Sama |
| Total nominal | 3.250.000 | 3.250.000 | Sama |
| Contoh transaction_id | LAB001, LAB002, LAB003, T204 | LAB001, LAB002, LAB003, T204 | Sama |

Data berisi 7 transaksi lama (T204-T210, tanggal 2026-11-22) dan 3 event uji (LAB001-LAB003, tanggal 2026-12-13). Karena itu angka berbeda dari contoh modul yang hanya memakai 3 event.

### 7.2 KPI (10 baris)

| Metrik | Nilai (rupiah) |
|---|---|
| total_transactions | 10 |
| total_amount | 3.250.000 |
| average_amount | 325.000 |
| minimum_amount | 125.000 |
| maximum_amount | 850.000 |

Hasil sama dengan perhitungan manual penjumlahan 10 nominal.

### 7.3 Kategori

| Kategori | Jumlah | Total nominal |
|---|---|---|
| Electronics | 3 | 1.450.000 |
| Fashion | 3 | 1.000.000 |
| Food | 4 | 800.000 |

Electronics memiliki nominal terbesar, sedangkan Food paling sering muncul. Jumlah ketiganya 3.250.000, sama dengan total KPI.

### 7.4 Metode pembayaran

| Metode | Jumlah | Total nominal |
|---|---|---|
| QRIS | 4 | 1.075.000 |
| Cash | 3 | 625.000 |
| Transfer | 2 | 700.000 |
| Credit Card | 1 | 850.000 |

QRIS adalah metode yang paling sering digunakan. Credit Card hanya satu transaksi tetapi bernilai besar (T206, Electronics).

### 7.5 Tren waktu (UTC)

| Tanggal | Jumlah | Total nominal |
|---|---|---|
| 2026-11-22 | 7 | 2.500.000 |
| 2026-12-13 | 3 | 750.000 |

Per jam: 2026-11-22 14:00 (7 transaksi) dan 2026-12-13 10:00 (3 transaksi). Jam 14:00 UTC sama dengan 22:00 WITA dan 10:00 UTC sama dengan 18:00 WITA. Hasil berasal dari **seluruh data (lama + uji)**, bukan hanya event uji.

### 7.6 Active parts

| Partition | Part | Rows | Marks | Disk | Compressed | Uncompressed |
|---|---|---|---|---|---|---|
| 202611 | 202611_2_2_0 | 7 | 2 | 766 B | 369 B | 285 B |
| 202612 | 202612_1_1_0 | 3 | 2 | 683 B | 288 B | 182 B |

Data tersebar di dua partisi karena rentang waktunya mencakup dua bulan berbeda. Total baris dari parts (7 + 3) sama dengan `count()`. Ukuran sangat kecil sehingga satu part memuat satu granule.

### 7.7 Execution plan

Query `SUM(amount)` dengan filter `2026-12-13 10:00:00` sampai sebelum `11:00:00` menghasilkan:

| Tahap indeks | Parts | Granules |
|---|---|---|
| MinMax | 1/2 | 1/2 |
| Partition (`toYYYYMM`) | 1/1 | 1/1 |
| PrimaryKey (binary search) | 1/1 | 1/1 |

Indeks MinMax menyaring satu dari dua part sehingga **partition pruning** terlihat bekerja. Pada tabel sekecil ini data skipping pada tingkat granule belum dapat diamati.

### 7.8 Benchmark

Query kategori dijalankan enam kali pada data yang tidak berubah (10 baris). Eksekusi pertama adalah warm-up.

| Pengulangan | Elapsed (detik) | Rows processed |
|---|---|---|
| Warm-up | 0,012 | 10 (tabel) |
| 1 | 0,006 | 10 |
| 2 | 0,004 | 10 |
| 3 | 0,006 | 10 |
| 4 | 0,006 | 10 |
| 5 | 0,006 | 10 |
| **Median** | **0,006** | |

Client ClickHouse tidak menampilkan baris *Processed rows*, sehingga jumlah baris tabel (10) dicantumkan sebagai konteks. Dengan 10 baris, waktu 4-12 milidetik didominasi overhead parsing dan koneksi. Ini benchmark lokal di MacBook M4 dengan Docker dan **bukan bukti skalabilitas**.

### 7.9 Uji data baru (end-to-end)

Event baru yang diuji:

```json
{"transaction_id":"LAB004","event_time":"2026-12-13T10:01:00Z","amount":50000,"category":"Food","payment_method":"QRIS"}
```

| Tahap | Iceberg | ClickHouse |
|---|---|---|
| Sebelum event baru | 10 | 10 |
| Sesudah writer memproses LAB004 | 11 | 10 |
| Sesudah `--refresh` | 11 | 11 |

Hasil refresh akhir: 11 baris, 11 ID unik, total nominal 3.300.000 di sumber dan target, `VALIDATION: SUCCESS`, `LOADING_TIME` 0,23 detik, `THROUGHPUT` 48,44 rows/s. Query `LAB004` di ClickHouse mengembalikan satu baris (50000, Food, QRIS).

> **Catatan kejujuran bukti:** pada screenshot 24-25, count ClickHouse dan `TARGET_BEFORE` sudah menunjukkan 11, karena LAB004 sudah ter-refresh sebelum screenshot sebelum/sesudah diambil. Tahap "sebelum" (10 di ClickHouse) dan "sesudah writer" (Iceberg 11, ClickHouse 10) pada tabel di atas mengikuti urutan alur yang dijalankan di modul. Bukti `VALIDATION: SUCCESS` dan baris LAB004 di ClickHouse terdokumentasi pada screenshot 26-27. Jika dosen menghendaki bukti jeda sinkronisasi yang lebih kuat, percobaan dapat diulang dengan ID baru (misalnya LAB005).

### 7.10 Kualitas data (11 baris)

| total_rows | unique_ids | negative_amount | missing_category | missing_payment |
|---|---|---|---|---|
| 11 | 11 | 0 | 0 | 0 |

Query pencarian ID berulang mengembalikan 0 baris, jadi tidak ada duplikasi. Setelah LAB004 masuk, kategori Food menjadi 5 transaksi (850.000) dan metode QRIS menjadi 5 transaksi; tabel pada 7.3-7.4 dihitung dari kondisi 10 baris.

## 8. Kendala dan Penyelesaian

| No. | Kendala / pesan error | Penyebab | Penyelesaian |
|---|---|---|---|
| 1 | `python3: can't open file '/home/iceberg/lab/iceberg-setup.py'` | Nama file di folder berbeda (`streaming_iceberg.py`). Mount Docker sudah benar. | Menyalin file ke nama sesuai modul: `cp streaming_iceberg.py iceberg-setup.py` dan `cp iceberg_summary.py streaming-aggregation.py`. |
| 2 | `Failed to find data source: kafka` | JAR konektor Kafka tidak tersedia di image Spark, dan writer dijalankan tanpa `--packages`. | Menjalankan writer dengan `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` (disesuaikan dengan Spark 3.5.5). |
| 3 | `AUTHENTICATION_FAILED` (Code 516) | Password diketik tersembunyi pada prompt dan salah ketik. Server dan user sudah benar. | Mengetik ulang dengan teliti, atau memberikan `--password` langsung pada perintah (khusus lab lokal). |
| 4 | `zsh: command not found: SELECT` | Perintah SQL diketik di terminal biasa, bukan di ClickHouse Client. | Masuk dulu ke `clickhouse-client` (prompt `clickhouse :)`), atau pakai `--query "..."`. |
| 5 | Perbaikan `query.awaitTermination()` tidak ditemukan | File `iceberg_summary.py` adalah script batch tanpa streaming query. | Tidak diubah. Script ini tidak dijalankan pada praktikum. |
| 6 | Jumlah data tidak 3 seperti contoh modul | Tabel Iceberg berisi data lama T204-T210. | Memakai angka aktual (10, 3.250.000) pada seluruh analisis. |
| 7 | Tab editor menampilkan peringatan pada file Python | Linter Python macOS tidak menemukan `pyspark`, yang hanya ada di container. | Diabaikan. `py_compile` di container berhasil dan loader berjalan. |

## 9. Jawaban Pertanyaan Refleksi

**1. Mengapa ClickHouse tidak langsung menerima data dari Iceberg?**
Pada rancangan ini ClickHouse menyimpan salinan datanya sendiri dalam tabel MergeTree. Iceberg dan ClickHouse adalah dua sistem terpisah, sehingga diperlukan loader yang membaca Iceberg dan menulis ke ClickHouse. Karena itu data baru di Iceberg tidak otomatis muncul di ClickHouse sampai loader dijalankan lagi.

**2. Apa perbedaan Kafka partition, Spark partition, ClickHouse partition, dan granule?**
Kafka partition adalah pembagian topic untuk paralelisme dan urutan pesan (topic `transactions` memiliki 3). Spark partition adalah pembagian dataset untuk komputasi paralel. ClickHouse partition adalah pengelompokan logis data tabel (di sini per bulan, `toYYYYMM`). Granule adalah unit logis pembacaan indeks sparse pada data part (umumnya sekitar 8.192 baris).

**3. Mengapa batch terakhir perlu dikirim?**
Buffer hanya dikirim otomatis saat mencapai 1.000 baris. Sisa baris yang kurang dari ukuran batch tidak akan memicu pengiriman, sehingga harus dikirim setelah loop selesai. Tanpa itu data akan hilang dan validasi jumlah gagal.

**4. Apa risiko full refresh?**
Loader melakukan `TRUNCATE` lalu insert. Jika proses gagal di tengah, tabel target hanya terisi sebagian. Cara ini juga tidak efisien untuk data besar dan tidak boleh dijalankan dua loader bersamaan. Untuk produksi diperlukan staging table dengan atomic swap atau pemuatan inkremental dengan kontrol idempotensi.

**5. Bagaimana membuktikan pipeline berhasil dan mengembangkan refresh otomatis?**
Keberhasilan dibuktikan dengan membandingkan jumlah baris, ID unik, dan total nominal antara Iceberg dan ClickHouse (`VALIDATION: SUCCESS`), lalu memeriksa sampel baris dan ID uji (LAB004). Refresh otomatis dapat dikembangkan dengan scheduler (cron atau Airflow) dan pemuatan inkremental berdasarkan snapshot Iceberg atau `event_time`.

## 10. Kesimpulan

1. ClickHouse berhasil ditambahkan ke pipeline Kafka, Spark, Iceberg, dan MinIO tanpa menghapus data atau konfigurasi lama.
2. Loader PySpark memindahkan data dari tabel Iceberg ke ClickHouse dengan batch 1.000 baris, dan validasi jumlah baris, ID unik, serta total nominal berhasil (10 baris lalu 11 baris setelah event LAB004).
3. Query OLAP (KPI, kategori, metode pembayaran, tren waktu) berjalan di ClickHouse dan konsisten dengan perhitungan manual.
4. Observasi `system.parts` dan `EXPLAIN` memperlihatkan data tersebar per partisi bulan dan partition pruning bekerja pada filter waktu.
5. Pembaruan serving layer masih manual dan batch. Kafka ke Iceberg bersifat streaming micro-batch, sedangkan Iceberg ke ClickHouse harus dijalankan ulang. Pipeline ini tidak tepat disebut real-time otomatis.
6. Benchmark lokal (median 0,006 detik pada 10 baris) bukan bukti skalabilitas.

## 11. Catatan Keamanan

- Kredensial pada `docker-compose.yml` dan script hanya untuk **lab lokal**. Ganti atau hapus sebelum repositori dipublikasikan.
- Jangan mengunggah folder `checkpoints/`, volume Docker, atau data sensitif.
- Port ClickHouse dibatasi ke `127.0.0.1` pada compose.
- Jangan menjalankan `docker compose down -v` karena menghapus volume data.

## 12. Daftar Pustaka

1. Universitas Pendidikan Nasional. RPS Analitik dan Skalabilitas Data (MK35).
2. Reis, J., & Housley, M. (2022). *Fundamentals of Data Engineering*. O'Reilly Media.
3. ClickHouse Documentation. https://clickhouse.com/docs
4. ClickHouse Python Integration. https://clickhouse.com/integrations/python
5. Apache Spark Structured Streaming + Kafka Integration Guide. https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html
6. Apache Iceberg Spark Queries. https://iceberg.apache.org/docs/latest/spark-queries/
7. Apache Iceberg Spark Structured Streaming. https://iceberg.apache.org/docs/latest/spark-structured-streaming/
8. Docker Compose Documentation. https://docs.docker.com/compose/
9. Modul Praktikum 13: Integrasi Apache Iceberg dengan ClickHouse (2026).
