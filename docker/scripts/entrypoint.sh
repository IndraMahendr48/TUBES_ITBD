#!/usr/bin/env bash
# Entrypoint satu image untuk semua peran. Peran ditentukan oleh env NODE_ROLE:
#   master  : NameNode + ResourceManager (start-dfs.sh / start-yarn.sh seperti Modul 3) + Jupyter
#   slave   : DataNode + NodeManager (dinyalakan dari master via SSH)
#   kafka   : ZooKeeper + Kafka broker (Modul 10)
set -e
source /etc/profile.d/bigdata-env.sh

# sshd dibutuhkan semua node (start-dfs.sh memakai SSH ke slave)
/usr/sbin/sshd

ROLE="${NODE_ROLE:-slave}"
echo "[entrypoint] role=$ROLE host=$(hostname)"

case "$ROLE" in
  master)
    exec sudo -u praktikan -H bash -lc /opt/bigdata/start-master.sh
    ;;
  kafka)
    exec sudo -u praktikan -H bash -lc /opt/bigdata/start-kafka.sh
    ;;
  slave)
    mkdir -p /home/praktikan/hadoopdata && chown -R praktikan:praktikan /home/praktikan/hadoopdata
    echo "[slave] menunggu perintah start-dfs.sh/start-yarn.sh dari master..."
    exec tail -f /dev/null
    ;;
esac
