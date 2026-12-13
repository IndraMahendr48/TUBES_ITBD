"""
Fase 2 & 3 (Batch Processing + MLlib -> HDFS output_parquet):
  - Membaca data mentah dari HDFS raw/batch/
  - Pembersihan data: filter, handling null & outlier (IQR), pisahkan clean/ vs rejected/
  - Transformasi: multi-table join, withColumn (total_value, delivery_days, is_late),
    groupBy + agregasi (bulanan, kategori, state, metode pembayaran)
  - Machine Learning (MLlib): K-Means clustering berbasis RFM (Recency, Frequency, Monetary)
    dengan StandardScaler dan evaluasi Silhouette Score
  - Menyimpan seluruh hasil ke HDFS dalam format Parquet:
      hdfs://master:8020/user/ubuntu/miniproject/output_parquet/batch/

Jalankan dari container master:
    spark-submit --master yarn /home/praktikan/miniproject/src/batch/03_process_batch_ml.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

BASE = "hdfs://master:8020/user/ubuntu/miniproject"
RAW = f"{BASE}/raw/batch"
CLEAN = f"{BASE}/clean/batch"
REJECTED = f"{BASE}/rejected/batch"
OUT = f"{BASE}/output_parquet/batch"


def main():
    spark = (
        SparkSession.builder
        .appName("miniproject-fase2-3-batch-etl-kmeans")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Baca tabel dari raw/batch/
    orders = spark.read.parquet(f"{RAW}/orders")
    items = spark.read.parquet(f"{RAW}/order_items")
    products = spark.read.parquet(f"{RAW}/products")
    cat_tr = spark.read.parquet(f"{RAW}/category_translation")
    customers = spark.read.parquet(f"{RAW}/customers")
    payments = spark.read.parquet(f"{RAW}/order_payments")

    # 2. Join multi-tabel
    joined = (
        items.alias("i")
        .join(orders.alias("o"), on="order_id", how="left")
        .join(customers.alias("c"), on="customer_id", how="left")
        .join(products.alias("p"), on="product_id", how="left")
        .join(cat_tr.alias("t"), on="product_category_name", how="left")
        .select(
            F.col("i.order_id"),
            F.col("i.order_item_id"),
            F.col("o.customer_id"),
            F.col("c.customer_unique_id"),
            F.col("c.customer_city"),
            F.col("c.customer_state"),
            F.col("o.order_status"),
            F.col("o.order_purchase_timestamp"),
            F.col("o.order_delivered_customer_date"),
            F.col("o.order_estimated_delivery_date"),
            F.col("i.product_id"),
            F.coalesce(
                F.col("t.product_category_name_english"),
                F.col("p.product_category_name"),
                F.lit("unknown"),
            ).alias("category"),
            F.col("i.price").cast("double").alias("price"),
            F.col("i.freight_value").cast("double").alias("freight_value"),
        )
    )

    raw_cnt = joined.count()

    # 3. Cleaning & Quarantine (clean/ vs rejected/)
    reject_cond = (
        F.col("order_id").isNull()
        | F.col("customer_unique_id").isNull()
        | F.col("order_purchase_timestamp").isNull()
        | F.col("price").isNull()
        | (F.col("price") <= 0)
        | F.col("freight_value").isNull()
        | (F.col("freight_value") < 0)
    )

    rejected_df = (
        joined.filter(reject_cond)
        .withColumn(
            "reject_reason",
            F.when(F.col("order_purchase_timestamp").isNull(), "null_timestamp")
            .when(F.col("price").isNull() | (F.col("price") <= 0), "invalid_price")
            .when(F.col("freight_value").isNull() | (F.col("freight_value") < 0), "invalid_freight")
            .otherwise("missing_key"),
        )
    )

    # Hitung batas outlier harga (IQR) pada data valid
    valid_df = joined.filter(~reject_cond)
    q1, q3 = valid_df.approxQuantile("price", [0.25, 0.75], 0.01)
    iqr = q3 - q1
    upper_fence = q3 + 1.5 * iqr

    clean_df = (
        valid_df
        .withColumn("total_item_value", F.round(F.col("price") + F.col("freight_value"), 2))
        .withColumn("order_year_month", F.date_format("order_purchase_timestamp", "yyyy-MM"))
        .withColumn(
            "delivery_days",
            F.when(
                F.col("order_delivered_customer_date").isNotNull(),
                F.datediff("order_delivered_customer_date", "order_purchase_timestamp"),
            ),
        )
        .withColumn(
            "is_late_delivery",
            F.when(
                F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_estimated_delivery_date").isNotNull(),
                F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"),
            ).otherwise(F.lit(False)),
        )
        .withColumn("is_price_outlier", F.col("price") > F.lit(upper_fence))
    )

    clean_df.write.mode("overwrite").parquet(f"{CLEAN}/order_items_enriched")
    rejected_df.write.mode("overwrite").parquet(f"{REJECTED}/order_items_rejected")

    clean_cnt = spark.read.parquet(f"{CLEAN}/order_items_enriched").count()
    rej_cnt = spark.read.parquet(f"{REJECTED}/order_items_rejected").count()
    assert raw_cnt == clean_cnt + rej_cnt, f"Mismatch: {raw_cnt} != {clean_cnt} + {rej_cnt}"
    print(f"[BATCH CLEAN] raw={raw_cnt}, clean={clean_cnt}, rejected={rej_cnt}, price_iqr_upper={upper_fence:.2f}")

    # 4. Agregasi Bisnis -> output_parquet/batch/
    delivered = clean_df.filter(F.col("order_status") == "delivered")

    monthly_sales = (
        delivered.groupBy("order_year_month")
        .agg(
            F.round(F.sum("total_item_value"), 2).alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders"),
            F.count("*").alias("total_items"),
            F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
            F.round(F.avg(F.col("is_late_delivery").cast("double")) * 100, 2).alias("late_delivery_pct"),
        )
        .orderBy("order_year_month")
    )
    monthly_sales.write.mode("overwrite").parquet(f"{OUT}/monthly_sales")

    category_sales = (
        delivered.groupBy("category")
        .agg(
            F.round(F.sum("total_item_value"), 2).alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders"),
            F.round(F.avg("price"), 2).alias("avg_price"),
        )
        .orderBy(F.desc("total_revenue"))
    )
    category_sales.write.mode("overwrite").parquet(f"{OUT}/category_sales")

    state_sales = (
        delivered.groupBy("customer_state")
        .agg(
            F.round(F.sum("total_item_value"), 2).alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders"),
            F.countDistinct("customer_unique_id").alias("unique_customers"),
        )
        .orderBy(F.desc("total_revenue"))
    )
    state_sales.write.mode("overwrite").parquet(f"{OUT}/state_sales")

    payment_summary = (
        payments.filter(F.col("payment_value") > 0)
        .groupBy("payment_type")
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("payment_value"), 2).alias("total_payment_value"),
            F.round(F.avg("payment_installments"), 2).alias("avg_installments"),
        )
        .orderBy(F.desc("total_payment_value"))
    )
    payment_summary.write.mode("overwrite").parquet(f"{OUT}/payment_summary")

    # 5. MLlib: K-Means Segmentasi Pelanggan berbasis RFM
    max_date = delivered.agg(F.max("order_purchase_timestamp")).collect()[0][0]
    rfm = (
        delivered.groupBy("customer_unique_id")
        .agg(
            F.datediff(F.lit(max_date), F.max("order_purchase_timestamp")).alias("recency_days"),
            F.countDistinct("order_id").alias("frequency"),
            F.round(F.sum("total_item_value"), 2).alias("monetary"),
        )
        .withColumn("log_frequency", F.log1p("frequency"))
        .withColumn("log_monetary", F.log1p("monetary"))
    )

    assembler = VectorAssembler(
        inputCols=["recency_days", "log_frequency", "log_monetary"],
        outputCol="raw_features",
    )
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)

    rfm_vec = assembler.transform(rfm)
    rfm_scaled = scaler.fit(rfm_vec).transform(rfm_vec)

    kmeans = KMeans(k=4, seed=42, featuresCol="features", predictionCol="cluster")
    model = kmeans.fit(rfm_scaled)
    rfm_pred = model.transform(rfm_scaled)

    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster")
    silhouette = evaluator.evaluate(rfm_pred)

    rfm_out = rfm_pred.select(
        "customer_unique_id", "recency_days", "frequency", "monetary", "cluster"
    )
    rfm_out.write.mode("overwrite").parquet(f"{OUT}/rfm_clusters")

    rfm_summary = (
        rfm_out.groupBy("cluster")
        .agg(
            F.count("*").alias("customer_count"),
            F.round(F.avg("recency_days"), 1).alias("avg_recency_days"),
            F.round(F.avg("frequency"), 2).alias("avg_frequency"),
            F.round(F.avg("monetary"), 2).alias("avg_monetary"),
        )
        .orderBy("cluster")
    )
    rfm_summary.write.mode("overwrite").parquet(f"{OUT}/rfm_summary")

    print(f"[MLlib K-Means RFM] customers={rfm_out.count()}, k=4, silhouette={silhouette:.4f}")
    rfm_summary.show(truncate=False)

    # Simpan ringkasan metadata untuk validasi
    meta = [{
        "raw_items": raw_cnt,
        "clean_items": clean_cnt,
        "rejected_items": rej_cnt,
        "price_iqr_upper": float(upper_fence),
        "rfm_customers": rfm_out.count(),
        "kmeans_k": 4,
        "silhouette_score": float(silhouette),
    }]
    spark.createDataFrame(meta).coalesce(1).write.mode("overwrite").json(f"{OUT}/metadata")
    print("BATCH PROCESSING & MLlib SELESAI.")
    spark.stop()


if __name__ == "__main__":
    main()
