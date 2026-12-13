"""
Fase 1 (Streaming Ingestion): Kafka -> Spark Structured Streaming -> HDFS (raw layer).
Menggunakan checkpointLocation di HDFS agar bersifat fault-tolerant (exactly-once
ke file sink): jika job dimatikan lalu dijalankan ulang, offset terakhir dilanjutkan
tanpa kehilangan atau menggandakan event.

Jalankan dari container master:
    # Mode availableNow (proses semua pesan yang ada lalu berhenti rapi):
    spark-submit --master yarn /home/praktikan/miniproject/src/streaming/02_stream_to_hdfs.py --mode availableNow

    # Mode continuous (jalan terus untuk demo live, hentikan dengan Ctrl+C):
    spark-submit --master yarn /home/praktikan/miniproject/src/streaming/02_stream_to_hdfs.py --mode continuous
"""
import argparse
from pyspark.sql import SparkSession, functions as F, types as T

RAW_PATH = "hdfs://master:8020/user/ubuntu/miniproject/raw/streaming/transactions"
CKPT_PATH = "hdfs://master:8020/user/ubuntu/miniproject/checkpoints/streaming_transactions"

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_timestamp", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("product_category", T.StringType()),
    T.StructField("customer_state", T.StringType()),
    T.StructField("payment_type", T.StringType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("freight_value", T.DoubleType()),
    T.StructField("is_injected_anomaly", T.BooleanType()),
    T.StructField("anomaly_type", T.StringType()),
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="ecommerce_transactions")
    ap.add_argument("--mode", choices=["availableNow", "continuous"], default="availableNow")
    args = ap.parse_args()

    spark = (
        SparkSession.builder
        .appName("miniproject-fase1-streaming-kafka-to-hdfs")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_kafka
        .select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("value").cast("string").alias("raw_json"),
            F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("d"),
        )
        .select(
            "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
            "d.*",
            F.to_date(F.to_timestamp("d.event_timestamp")).alias("ingest_date"),
        )
    )

    writer = (
        parsed.writeStream
        .format("parquet")
        .option("path", RAW_PATH)
        .option("checkpointLocation", CKPT_PATH)
        .partitionBy("ingest_date")
        .outputMode("append")
    )

    if args.mode == "availableNow":
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime="5 seconds").start()

    query.awaitTermination()

    total = spark.read.parquet(RAW_PATH).count()
    distinct_ids = spark.read.parquet(RAW_PATH).select("event_id").distinct().count()
    print(f"HDFS raw streaming saat ini: total={total}, distinct_event_id={distinct_ids}")
    spark.stop()


if __name__ == "__main__":
    main()
