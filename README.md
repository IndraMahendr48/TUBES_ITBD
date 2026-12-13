# Mini Project ITBD: Big Data Pipeline E-Commerce

Pipeline Big Data end-to-end (batch + streaming) untuk Modul 15 *Infrastruktur dan Teknologi Big Data*.

## 1. Infrastruktur

Cluster dijalankan dengan **Docker Compose**, menggantikan VirtualBox dari Modul 1–3.

> **Alasan (untuk laporan):** laptop yang dipakai adalah MacBook Apple Silicon (M4). VirtualBox 6.1 yang dipakai di modul tidak berjalan di Apple Silicon, dan image Ubuntu amd64 tidak bisa di-virtualisasi native. Docker menyediakan node-node Linux terpisah (hostname, IP, proses, dan disk masing-masing) yang terhubung lewat jaringan virtual. Topologi, versi software, user, dan path tetap mengikuti modul, sehingga semua perintah di modul bisa dipakai apa adanya.

| Node (container) | Peran | Sesuai modul |
|---|---|---|
| `master` | NameNode, SecondaryNameNode, ResourceManager, Spark client, Jupyter | Modul 3, 6, 13 |
| `slave1` | DataNode, NodeManager | Modul 3 |
| `slave2` | DataNode, NodeManager | Modul 3 |
| `kafka` | ZooKeeper + Kafka broker | Modul 10 |
| `mysql` | MySQL 8.0 (sumber data batch) | Modul 9 |

| Software | Versi | Lokasi |
|---|---|---|
| Java | OpenJDK 8 | `/usr/lib/jvm/java-8-openjdk` (alias `...-amd64` juga ada) |
| Hadoop | 3.2.1 | `/usr/local/Hadoop` |
| Spark | 3.5.1 (hadoop3) | `/usr/local/spark` |
| Kafka | 2.12-3.4.0 | `/usr/local/kafka` |
| JDBC | mysql-connector-j 8.0.33 | `~/mysql-connector-j-8.0.33.jar` dan `$SPARK_HOME/jars` |
| User Linux | `praktikan` | HDFS: `hdfs://master:8020`, replikasi 2 |

Resource YARN: 2 NodeManager × 2560 MB / 2 vcore (disesuaikan dengan Docker Desktop 8 GB).

## 2. Cara Menjalankan

```bash
cd miniproject
docker compose up -d --build      # pertama kali: build image (~5 menit)
docker logs -f master             # tunggu sampai muncul "[master] cluster siap"
```

Untuk masuk ke master (seperti SSH ke VM master di modul):
```bash
docker exec -it -u praktikan master bash
jps                               # NameNode, SecondaryNameNode, ResourceManager
hdfs dfsadmin -report             # Live datanodes (2)
yarn node -list                   # 2 node RUNNING
```

Mematikan cluster: `docker compose stop` (data HDFS, Kafka, dan MySQL tetap tersimpan di Docker volume).
Reset total: `docker compose down -v`.

### Web UI (dari browser Mac)
| Layanan | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Jupyter Notebook | http://localhost:8888 (pilih kernel **PySpark (YARN)**) |
| Spark UI (saat job jalan) | http://localhost:4040 |

### Koneksi layanan
| Dari | Alamat |
|---|---|
| Spark/Python di dalam cluster → MySQL | `jdbc:mysql://mysql:3306/ecommerce` (user/pass `praktikan`) |
| Spark/Python di dalam cluster → Kafka | `kafka:9092` |
| Mac → MySQL (DBeaver/TablePlus) | `localhost:3308` |
| Mac → Kafka | `localhost:29092` |

## 3. Uji Infrastruktur

```bash
docker exec -u praktikan master bash -lc "spark-submit miniproject/src/tests/smoke_test.py"
```
Output yang diharapkan: `SMOKE TEST PASSED` (Spark on YARN, Parquet di HDFS, JDBC MySQL, Kafka → Structured Streaming → HDFS).
Untuk Jupyter, buka `notebooks/00_cek_koneksi.ipynb`.

## 4. Struktur Folder

```
miniproject/
├── docker-compose.yml
├── docker/            # Dockerfile, konfigurasi Hadoop/Spark, skrip startup
├── data/olist/        # dataset Olist (CSV) – diunduh manual dari Kaggle
├── src/batch/         # pipeline batch  (MySQL → HDFS → Parquet)
├── src/streaming/     # pipeline streaming (generator → Kafka → HDFS)
├── src/tests/         # smoke test
└── notebooks/         # dashboard & validasi
```

Folder `miniproject/` ini di-mount ke `/home/praktikan/miniproject` di container `master`.

## 5. Struktur HDFS

```
/user/ubuntu/miniproject/
├── raw/            # data mentah hasil ingestion (audit)
├── clean/          # data bersih
├── rejected/       # data kotor hasil karantina (audit kualitas)
├── checkpoints/    # checkpoint Spark Structured Streaming (exactly-once)
└── output_parquet/ # hasil agregasi, K-Means RFM & deteksi anomali untuk dashboard
```

## 6. Urutan Menjalankan Pipeline (Fase 1 – 4)

### Fase 1 — Data Ingestion (Batch & Streaming)
1. Unduh dataset [Brazilian E-Commerce Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) dan ekstrak ke `data/olist/`.
2. Muat 9 tabel CSV ke MySQL + rekonsiliasi:
   ```bash
   bash src/batch/01_load_mysql.sh
   ```
3. Batch ingestion MySQL → HDFS (`raw/batch/`) via PySpark JDBC paralel:
   ```bash
   docker exec -u praktikan master bash -lc \
     "spark-submit --master yarn --jars ~/mysql-connector-j-8.0.33.jar /home/praktikan/miniproject/src/batch/02_ingest_jdbc.py"
   ```
4. Streaming ingestion Generator → Kafka → Spark Structured Streaming (dengan checkpoint) → HDFS (`raw/streaming/`):
   ```bash
   docker exec -u praktikan master bash -lc \
     "python3 /home/praktikan/miniproject/src/streaming/01_producer_transactions.py --count 1000 --seed 101"
   docker exec -u praktikan master bash -lc \
     "spark-submit --master yarn /home/praktikan/miniproject/src/streaming/02_stream_to_hdfs.py --mode availableNow"
   ```

### Fase 2 & 3 — Processing, MLlib & Data Loading (`output_parquet/`)
```bash
# Batch ETL + K-Means RFM (k=4, Silhouette = 0.5335)
docker exec -u praktikan master bash -lc \
  "spark-submit --master yarn /home/praktikan/miniproject/src/batch/03_process_batch_ml.py"

# Streaming Cleaning + Deteksi Anomali/Fraud (IQR/Z-Score + Aturan Bisnis, Recall = 100%)
docker exec -u praktikan master bash -lc \
  "spark-submit --master yarn /home/praktikan/miniproject/src/streaming/03_process_streaming_anomaly.py"
```

### Fase 4 — Dashboard & Validasi Keandalan
Buka Jupyter Notebook di http://localhost:8888 (kernel **PySpark (YARN)**):
- `notebooks/01_dashboard_ecommerce.ipynb` — Dashboard interaktif (Plotly + ipywidgets)
- `notebooks/02_validasi_keandalan.ipynb` — Audit rekonsiliasi 100% seluruh layer & bukti checkpoint

