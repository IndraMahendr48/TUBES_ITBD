#!/usr/bin/env bash
# ZooKeeper + Kafka broker, mengikuti Modul 10 (mode ZooKeeper, bukan KRaft).
set -e
source /etc/profile.d/bigdata-env.sh
cd /usr/local/kafka
DATA=/home/praktikan/kafkadata
mkdir -p $DATA/zookeeper $DATA/kafka-logs

sed -i "s#^dataDir=.*#dataDir=$DATA/zookeeper#" config/zookeeper.properties

# Listener INTERNAL untuk container lain (kafka:9092),
# EXTERNAL untuk akses dari Mac (localhost:29092)
cat > config/server-docker.properties <<EOF
broker.id=0
listeners=INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:29092
advertised.listeners=INTERNAL://kafka:9092,EXTERNAL://localhost:29092
listener.security.protocol.map=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
inter.broker.listener.name=INTERNAL
log.dirs=$DATA/kafka-logs
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=168
zookeeper.connect=localhost:2181
auto.create.topics.enable=true
EOF

export KAFKA_HEAP_OPTS="-Xmx512m -Xms256m"
bin/zookeeper-server-start.sh -daemon config/zookeeper.properties
until nc -z localhost 2181; do sleep 1; done
echo "[kafka] ZooKeeper siap, menyalakan broker"
exec bin/kafka-server-start.sh config/server-docker.properties
