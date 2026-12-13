#!/usr/bin/env bash
# Menyalakan cluster dari master, sama seperti Modul 3 (start-dfs.sh & start-yarn.sh).
set -e
source /etc/profile.d/bigdata-env.sh
cd /home/praktikan
mkdir -p hadoopdata/logs

# 1. Tunggu slave1 & slave2 bisa di-SSH
for h in slave1 slave2; do
  until ssh -o ConnectTimeout=2 "$h" true 2>/dev/null; do
    echo "[master] menunggu $h ..."; sleep 2
  done
done

# 2. Format NameNode hanya pada boot pertama (data persisten di volume)
if [ ! -d hadoopdata/hdfs/namenode/current ]; then
  echo "[master] format NameNode (boot pertama)"
  hdfs namenode -format -force -nonInteractive
fi

# 3. Start HDFS & YARN
start-dfs.sh
start-yarn.sh

# 4. Tunggu HDFS keluar dari safemode
hdfs dfsadmin -safemode wait

# 5. Siapkan direktori HDFS + arsip jar Spark (sekali saja)
hdfs dfs -mkdir -p /tmp /user/praktikan /user/ubuntu/miniproject /apps/spark
hdfs dfs -chmod 1777 /tmp
if ! hdfs dfs -test -e /apps/spark/spark-jars.zip; then
  echo "[master] upload jar Spark ke HDFS"
  (cd "$SPARK_HOME/jars" && zip -q -0 -r /tmp/spark-jars.zip .)
  hdfs dfs -put -f /tmp/spark-jars.zip /apps/spark/spark-jars.zip
  rm -f /tmp/spark-jars.zip
fi

echo "[master] cluster siap"
hdfs dfsadmin -report | grep -E "Live datanodes|Name:" || true
yarn node -list || true

# 6. Jupyter Notebook (Modul 13) di port 8888
cd /home/praktikan/miniproject
exec python3 -m notebook --ip=0.0.0.0 --port=8888 --no-browser \
  --IdentityProvider.token='' --ServerApp.password='' \
  --ServerApp.root_dir=/home/praktikan/miniproject
