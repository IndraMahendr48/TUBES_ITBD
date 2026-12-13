"""
Fase 1 (Batch Ingestion): MySQL -> HDFS (raw layer) menggunakan PySpark JDBC.
Sesuai Modul 9 & Modul 15:
  - Membaca 9 tabel Olist dari MySQL database `ecommerce` secara paralel
    menggunakan `partitionColumn="row_id"` (kecuali tabel kecil category_translation).
  - Menyimpan apa adanya ke HDFS: hdfs://master:8020/user/ubuntu/miniproject/raw/batch/<table>
  - Melakukan rekonsiliasi jumlah baris MySQL vs HDFS raw untuk memastikan
    tidak ada data hilang atau corrupt (kriteria Keandalan Pipeline 40%).

Jalankan dari container master:
    spark-submit --master yarn --jars ~/mysql-connector-j-8.0.33.jar \
        /home/praktikan/miniproject/src/batch/02_ingest_jdbc.py
"""
import json
from pyspark.sql import SparkSession

JDBC_URL = "jdbc:mysql://mysql:3306/ecommerce?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Jakarta"
JDBC_PROPS = {
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": "praktikan",
    "password": "praktikan",
    "fetchsize": "10000",
}
RAW_BASE = "hdfs://master:8020/user/ubuntu/miniproject/raw/batch"

# (nama_tabel, jumlah_partisi_jdbc; 1 = tanpa partitionColumn)
TABLES = [
    ("customers", 4),
    ("sellers", 2),
    ("products", 2),
    ("category_translation", 1),
    ("orders", 4),
    ("order_items", 4),
    ("order_payments", 4),
    ("order_reviews", 4),
    ("geolocation", 8),
]


def get_bounds(spark, table):
    q = f"(SELECT COUNT(*) AS cnt, COALESCE(MIN(row_id), 1) AS lo, COALESCE(MAX(row_id), 1) AS hi FROM {table}) t"
    row = spark.read.jdbc(JDBC_URL, q, properties=JDBC_PROPS).collect()[0]
    return int(row["cnt"]), int(row["lo"]), int(row["hi"])


def main():
    spark = (
        SparkSession.builder
        .appName("miniproject-fase1-batch-jdbc-ingest")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    report = []
    all_ok = True
    print(f"{'tabel':<22}{'MySQL':>10}{'HDFS raw':>10}{'partisi':>9}  status")
    print("-" * 60)

    for table, num_parts in TABLES:
        if num_parts > 1:
            mysql_cnt, lo, hi = get_bounds(spark, table)
            df = spark.read.jdbc(
                url=JDBC_URL,
                table=table,
                column="row_id",
                lowerBound=lo,
                upperBound=hi,
                numPartitions=num_parts,
                properties=JDBC_PROPS,
            )
        else:
            df = spark.read.jdbc(url=JDBC_URL, table=table, properties=JDBC_PROPS)
            mysql_cnt = df.count()

        out_path = f"{RAW_BASE}/{table}"
        df.write.mode("overwrite").parquet(out_path)

        hdfs_cnt = spark.read.parquet(out_path).count()
        ok = (hdfs_cnt == mysql_cnt)
        all_ok = all_ok and ok
        status = "OK" if ok else "MISMATCH"
        print(f"{table:<22}{mysql_cnt:>10}{hdfs_cnt:>10}{num_parts:>9}  {status}")
        report.append({
            "table": table,
            "mysql_count": mysql_cnt,
            "hdfs_raw_count": hdfs_cnt,
            "partitions": num_parts,
            "status": status,
        })

    # Simpan log rekonsiliasi ke HDFS & lokal agar bisa dibaca notebook validasi
    spark.createDataFrame(report).coalesce(1).write.mode("overwrite").json(f"{RAW_BASE}/reconciliation")
    print("-" * 60)
    print("BATCH INGESTION OK (SEMUA COCOK)" if all_ok else "BATCH INGESTION GAGAL (ADA SELISIH)")
    spark.stop()
    if not all_ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
