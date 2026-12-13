"""
Fase 2 & 3 (Streaming Processing & Anomaly Detection -> HDFS output_parquet):
  - Membaca event mentah dari HDFS raw/streaming/transactions
  - Cleaning & Quarantine: pisahkan data kotor (null customer_id, null category,
    price <= 0) ke rejected/streaming/, dan data valid ke clean/streaming/
    dengan bukti rekonsiliasi raw == clean + rejected
  - Deteksi Anomali/Fraud (Statistik IQR/Z-Score + Aturan Bisnis):
      1. Price outlier: price > Q3 + 3*IQR atau z_score > 3.5 per kategori
      2. Quantity spike: quantity >= 15
      3. Rapid burst: >= 5 transaksi dari customer yang sama dalam window 1 menit
  - Evaluasi Precision, Recall, F1 terhadap label ground-truth dari generator
  - Menyimpan hasil ke HDFS Parquet:
      hdfs://master:8020/user/ubuntu/miniproject/output_parquet/streaming/

Jalankan dari container master:
    spark-submit --master yarn /home/praktikan/miniproject/src/streaming/03_process_streaming_anomaly.py
"""
from pyspark.sql import SparkSession, functions as F

BASE = "hdfs://master:8020/user/ubuntu/miniproject"
RAW = f"{BASE}/raw/streaming/transactions"
CLEAN = f"{BASE}/clean/streaming"
REJECTED = f"{BASE}/rejected/streaming"
OUT = f"{BASE}/output_parquet/streaming"


def main():
    spark = (
        SparkSession.builder
        .appName("miniproject-fase2-3-streaming-anomaly")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_df = spark.read.parquet(RAW).withColumn("event_ts", F.to_timestamp("event_timestamp"))
    raw_cnt = raw_df.count()

    # 1. Cleaning & Quarantine
    reject_cond = (
        F.col("customer_id").isNull()
        | F.col("product_category").isNull()
        | F.col("price").isNull()
        | (F.col("price") <= 0)
        | F.col("quantity").isNull()
        | (F.col("quantity") <= 0)
    )

    rejected_df = (
        raw_df.filter(reject_cond)
        .withColumn(
            "reject_reason",
            F.when(F.col("customer_id").isNull(), "null_customer_id")
            .when(F.col("product_category").isNull(), "null_category")
            .when(F.col("price").isNull() | (F.col("price") <= 0), "invalid_price")
            .otherwise("invalid_quantity"),
        )
    )

    clean_df = (
        raw_df.filter(~reject_cond)
        .withColumn("total_amount", F.round(F.col("price") * F.col("quantity") + F.col("freight_value"), 2))
        .withColumn("event_minute", F.date_trunc("minute", F.col("event_ts")))
    )

    clean_df.write.mode("overwrite").parquet(f"{CLEAN}/transactions_clean")
    rejected_df.write.mode("overwrite").parquet(f"{REJECTED}/transactions_rejected")

    clean_cnt = spark.read.parquet(f"{CLEAN}/transactions_clean").count()
    rej_cnt = spark.read.parquet(f"{REJECTED}/transactions_rejected").count()
    assert raw_cnt == clean_cnt + rej_cnt, f"Mismatch: {raw_cnt} != {clean_cnt} + {rej_cnt}"
    print(f"[STREAMING CLEAN] raw={raw_cnt}, clean={clean_cnt}, rejected={rej_cnt}")

    # 2. Statistik per kategori (mean, stddev, Q1, Q3, IQR)
    cat_stats = (
        clean_df.groupBy("product_category")
        .agg(
            F.avg("price").alias("cat_mean_price"),
            F.stddev("price").alias("cat_std_price"),
            F.expr("percentile_approx(price, 0.25)").alias("cat_q1"),
            F.expr("percentile_approx(price, 0.75)").alias("cat_q3"),
        )
        .withColumn("cat_iqr", F.col("cat_q3") - F.col("cat_q1"))
        .withColumn("cat_iqr_upper", F.col("cat_q3") + 3.0 * F.col("cat_iqr"))
    )

    # 3. Frekuensi transaksi per customer per 1 menit (deteksi rapid burst)
    burst_counts = (
        clean_df.groupBy("customer_id", "event_minute")
        .agg(F.count("*").alias("tx_count_1m"))
    )

    # 4. Gabungkan & terapkan aturan deteksi anomali
    scored = (
        clean_df
        .join(cat_stats, on="product_category", how="left")
        .join(burst_counts, on=["customer_id", "event_minute"], how="left")
        .withColumn(
            "price_zscore",
            F.when(F.col("cat_std_price") > 0, (F.col("price") - F.col("cat_mean_price")) / F.col("cat_std_price"))
            .otherwise(F.lit(0.0)),
        )
        .withColumn("rule_price_outlier", (F.col("price") > F.col("cat_iqr_upper")) | (F.col("price_zscore") > 3.5))
        .withColumn("rule_qty_spike", F.col("quantity") >= 15)
        .withColumn("rule_rapid_burst", F.col("tx_count_1m") >= 5)
        .withColumn(
            "is_detected_anomaly",
            F.col("rule_price_outlier") | F.col("rule_qty_spike") | F.col("rule_rapid_burst"),
        )
        .withColumn(
            "detected_reason",
            F.when(F.col("rule_rapid_burst"), "rapid_burst")
            .when(F.col("rule_price_outlier"), "high_value_outlier")
            .when(F.col("rule_qty_spike"), "qty_spike")
            .otherwise("normal"),
        )
    )

    scored.write.mode("overwrite").parquet(f"{OUT}/transactions_scored")

    # 5. Agregasi untuk dashboard
    anomaly_summary = (
        scored.groupBy("detected_reason", "is_detected_anomaly")
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("total_amount"), 2).alias("total_amount"),
            F.round(F.avg("price"), 2).alias("avg_price"),
        )
        .orderBy(F.desc("tx_count"))
    )
    anomaly_summary.write.mode("overwrite").parquet(f"{OUT}/anomaly_summary")

    minute_metrics = (
        scored.groupBy("event_minute")
        .agg(
            F.count("*").alias("tx_count"),
            F.sum(F.col("is_detected_anomaly").cast("int")).alias("anomaly_count"),
            F.round(F.sum("total_amount"), 2).alias("total_amount"),
        )
        .orderBy("event_minute")
    )
    minute_metrics.write.mode("overwrite").parquet(f"{OUT}/minute_metrics")

    # 6. Evaluasi Precision / Recall terhadap label ground-truth generator
    tp = scored.filter(F.col("is_detected_anomaly") & F.col("is_injected_anomaly")).count()
    fp = scored.filter(F.col("is_detected_anomaly") & (~F.col("is_injected_anomaly"))).count()
    fn = scored.filter((~F.col("is_detected_anomaly")) & F.col("is_injected_anomaly")).count()
    tn = scored.filter((~F.col("is_detected_anomaly")) & (~F.col("is_injected_anomaly"))).count()
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0

    eval_row = [{
        "raw_count": raw_cnt,
        "clean_count": clean_cnt,
        "rejected_count": rej_cnt,
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1_score": round(f1, 4),
    }]
    spark.createDataFrame(eval_row).coalesce(1).write.mode("overwrite").json(f"{OUT}/eval_metrics")

    print(f"[ANOMALY EVAL] TP={tp}, FP={fp}, FN={fn}, TN={tn} | Precision={precision:.4f}, Recall={recall:.4f}, F1={f1:.4f}")
    anomaly_summary.show(truncate=False)
    print("STREAMING PROCESSING & ANOMALY DETECTION SELESAI.")
    spark.stop()


if __name__ == "__main__":
    main()
