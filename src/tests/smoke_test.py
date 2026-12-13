"""
Smoke test infrastruktur mini project.
Jalankan dari container master:
    spark-submit /home/praktikan/miniproject/src/tests/smoke_test.py
Menguji: Spark on YARN, tulis/baca Parquet di HDFS, JDBC ke MySQL, Kafka -> Structured Streaming -> HDFS.
"""
import time
from pyspark.sql import SparkSession, functions as F

BASE = "hdfs://master:8020/user/ubuntu/miniproject/_smoketest"

spark = SparkSession.builder.appName("smoke-test").getOrCreate()
sc = spark.sparkContext
print(f"[1] Spark {spark.version} | master={sc.master} | appId={sc.applicationId}")

# 1. Komputasi terdistribusi + Parquet di HDFS
df = spark.range(0, 1_000_000).withColumn("bucket", F.col("id") % 10)
df.write.mode("overwrite").parquet(f"{BASE}/parquet")
cnt = spark.read.parquet(f"{BASE}/parquet").groupBy("bucket").count().count()
print(f"[2] HDFS Parquet OK, groups={cnt}")

# 2. JDBC MySQL
jdbc = spark.read.format("jdbc").options(
    url="jdbc:mysql://mysql:3306/ecommerce",
    driver="com.mysql.cj.jdbc.Driver",
    user="praktikan", password="praktikan",
    query="SELECT VERSION() AS v, NOW() AS t",
).load().collect()[0]
print(f"[3] MySQL JDBC OK, version={jdbc['v']}")

# 3. Kafka -> Structured Streaming -> HDFS (dengan checkpoint)
from kafka import KafkaProducer
import json
topic = "smoketest"
p = KafkaProducer(bootstrap_servers="kafka:9092",
                  value_serializer=lambda v: json.dumps(v).encode())
for i in range(100):
    p.send(topic, {"i": i})
p.flush()

q = (spark.readStream.format("kafka")
     .option("kafka.bootstrap.servers", "kafka:9092")
     .option("subscribe", topic)
     .option("startingOffsets", "earliest").load()
     .selectExpr("CAST(value AS STRING) AS value")
     .writeStream.format("parquet")
     .option("path", f"{BASE}/stream")
     .option("checkpointLocation", f"{BASE}/stream_ckpt")
     .trigger(availableNow=True).start())
q.awaitTermination()
n = spark.read.parquet(f"{BASE}/stream").count()
print(f"[4] Kafka -> Streaming -> HDFS OK, rows={n}")

print("SMOKE TEST PASSED")
spark.stop()
