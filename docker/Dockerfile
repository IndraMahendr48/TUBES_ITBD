# syntax=docker/dockerfile:1.6
# ---------------------------------------------------------------------------
# Image "itbd-bigdata": dipakai oleh master, slave1, slave2, dan kafka.
# Versi software mengikuti Modul ITBD:
#   OpenJDK 8, Hadoop 3.2.1, Spark 3.5.1 (hadoop3), Kafka 2.12-3.4.0,
#   mysql-connector-j 8.0.33, user Linux "praktikan".
# Perbedaan dari modul: VirtualBox diganti container Docker (Mac Apple Silicon).
# ---------------------------------------------------------------------------
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive TZ=Asia/Jakarta

# Modul 2: Java 8, SSH, PDSH + Python (Modul 6/13)
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-8-jdk-headless openssh-server openssh-client pdsh \
        python3 python3-pip python3-dev sudo tzdata procps net-tools \
        iputils-ping netcat-openbsd curl nano vim less zip unzip ca-certificates \
        mysql-client \
    && rm -rf /var/lib/apt/lists/* \
    # JAVA_HOME arsitektur-netral + alias agar path modul (amd64) tetap valid
    && JDIR=$(dirname $(dirname $(readlink -f $(which javac)))) \
    && ln -s "$JDIR" /usr/lib/jvm/java-8-openjdk \
    && ( [ -e /usr/lib/jvm/java-8-openjdk-amd64 ] || ln -s "$JDIR" /usr/lib/jvm/java-8-openjdk-amd64 )

# User praktikan (sama seperti modul) dengan sudo tanpa password
RUN useradd -m -s /bin/bash praktikan \
    && echo "praktikan:praktikan" | chpasswd \
    && echo "praktikan ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/praktikan

# Library Python: pyspark berasal dari $SPARK_HOME, jadi tidak di-install via pip
RUN pip3 install --no-cache-dir \
        "numpy<2" "pandas==2.1.4" "pyarrow==14.0.2" \
        matplotlib seaborn plotly ipywidgets \
        notebook==7.2.2 ipykernel \
        kafka-python-ng faker pymysql sqlalchemy cryptography

# Hadoop 3.2.1 -> /usr/local/Hadoop (H kapital, Modul 2)
RUN --mount=type=bind,source=downloads,target=/dl \
    tar -xzf /dl/hadoop-3.2.1.tar.gz -C /usr/local \
    && mv /usr/local/hadoop-3.2.1 /usr/local/Hadoop \
    && rm -rf /usr/local/Hadoop/share/doc \
    && chown -R praktikan:praktikan /usr/local/Hadoop

# Spark 3.5.1 -> /usr/local/spark (Modul 6) + konektor Kafka & MySQL di jars/
RUN --mount=type=bind,source=downloads,target=/dl \
    tar -xzf /dl/spark-3.5.1-bin-hadoop3.tgz -C /usr/local \
    && mv /usr/local/spark-3.5.1-bin-hadoop3 /usr/local/spark \
    && cp /dl/mysql-connector-j-8.0.33.jar \
          /dl/spark-sql-kafka-0-10_2.12-3.5.1.jar \
          /dl/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
          /dl/kafka-clients-3.4.1.jar \
          /dl/commons-pool2-2.11.1.jar /usr/local/spark/jars/ \
    && cp /dl/mysql-connector-j-8.0.33.jar /home/praktikan/ \
    && chown -R praktikan:praktikan /usr/local/spark /home/praktikan

# Kafka 2.12-3.4.0 -> /usr/local/kafka (Modul 10)
RUN --mount=type=bind,source=downloads,target=/dl \
    tar -xzf /dl/kafka_2.12-3.4.0.tgz -C /usr/local \
    && mv /usr/local/kafka_2.12-3.4.0 /usr/local/kafka \
    && chown -R praktikan:praktikan /usr/local/kafka

# Konfigurasi
COPY config/bigdata-env.sh /etc/profile.d/bigdata-env.sh
COPY --chown=praktikan:praktikan config/hadoop/ /usr/local/Hadoop/etc/hadoop/
COPY --chown=praktikan:praktikan config/spark/ /usr/local/spark/conf/
COPY --chown=praktikan:praktikan config/jupyter/kernel.json /home/praktikan/.local/share/jupyter/kernels/pyspark/kernel.json
COPY scripts/ /opt/bigdata/
RUN chmod +x /opt/bigdata/*.sh /usr/local/spark/conf/spark-env.sh \
    && printf 'export JAVA_HOME=/usr/lib/jvm/java-8-openjdk\nexport PDSH_RCMD_TYPE=ssh\nexport HADOOP_LOG_DIR=/home/praktikan/hadoopdata/logs\n' >> /usr/local/Hadoop/etc/hadoop/hadoop-env.sh \
    && echo "source /etc/profile.d/bigdata-env.sh" >> /home/praktikan/.bashrc \
    && echo "source /etc/profile.d/bigdata-env.sh" >> /root/.bashrc \
    && echo "source /etc/profile.d/bigdata-env.sh" >> /home/praktikan/.profile

# SSH tanpa password antar node (Modul 3). Image yang sama = key yang sama.
RUN mkdir -p /var/run/sshd && ssh-keygen -A \
    && su praktikan -c "mkdir -p ~/.ssh && ssh-keygen -t rsa -N '' -f ~/.ssh/id_rsa \
        && cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys \
        && printf 'Host *\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n  LogLevel ERROR\n' > ~/.ssh/config \
        && chmod 600 ~/.ssh/config" \
    && echo "PermitUserEnvironment yes" >> /etc/ssh/sshd_config \
    # direktori data HDFS (di-mount sebagai volume agar persisten)
    && mkdir -p /home/praktikan/hadoopdata /home/praktikan/kafkadata /home/praktikan/miniproject \
    && chown -R praktikan:praktikan /home/praktikan

WORKDIR /home/praktikan
EXPOSE 22 8020 9870 8088 8042 9864 8888 4040 9092
ENTRYPOINT ["/opt/bigdata/entrypoint.sh"]
