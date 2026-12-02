# Image duy nhất cho mọi vai trò: namenode, datanode, spark-master, spark-worker, history, tools.
# Vai trò chọn bằng đối số của entrypoint. Phiên bản được ghim ở đây (NFR-1).
# Build (từ thư mục gốc repo):
#   docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker
FROM eclipse-temurin:11-jdk-jammy

ARG HADOOP_VERSION=3.4.1
ARG SPARK_VERSION=3.5.3
ARG TORCH_VERSION=2.5.1
ARG APACHE_MIRROR=https://repo.huaweicloud.com/apache
ARG MAVEN_MIRROR=https://repo1.maven.org/maven2
ARG KAFKA_CONNECTOR_VERSION=3.5.3
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    PIP_NO_CACHE_DIR=1 \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    SPARK_HOME=/opt/spark \
    SPARK_CONF_DIR=/opt/spark/conf \
    HADOOP_HEAPSIZE_MAX=1g \
    HDFS_NAMENODE_USER=root \
    HDFS_DATANODE_USER=root \
    HDFS_SECONDARYNAMENODE_USER=root \
    PATH=/opt/hadoop/bin:/opt/spark/bin:${PATH}

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      python3 python3-pip python-is-python3 curl ca-certificates git procps \
 && rm -rf /var/lib/apt/lists/*

# Hadoop và Spark: tải từ mirror (archive.apache.org chỉ đạt ~5 KB/s), kiểm SHA-512 theo checksum
# chính thức của Apache. Mỗi cái một lớp riêng để tải xong thì được cache khi cái kia lỗi.
# Dùng lại kho chính thức: --build-arg APACHE_MIRROR=https://archive.apache.org/dist
COPY fetch_apache.sh /usr/local/bin/fetch_apache.sh
RUN sed -i 's/\r$//' /usr/local/bin/fetch_apache.sh && chmod +x /usr/local/bin/fetch_apache.sh

RUN fetch_apache.sh "hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" "/opt/hadoop-${HADOOP_VERSION}" \
 && mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop

RUN fetch_apache.sh "spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" "/opt/spark-${SPARK_VERSION}-bin-hadoop3" \
 && mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" /opt/spark

# X1 (Phase 7): đóng sẵn spark-sql-kafka vào /opt/spark/jars (không dùng --packages lúc chạy, vì Ivy cần mạng).
# KAFKA_CONNECTOR_VERSION phải bằng SPARK_VERSION. Mỗi jar kiểm SHA-1 của Maven Central (file .sha1 có thể chỉ chứa
# hash, không có tên file); lệch thì build dừng.
RUN set -eu; \
    for jar in \
      "org/apache/spark/spark-sql-kafka-0-10_2.12/${KAFKA_CONNECTOR_VERSION}/spark-sql-kafka-0-10_2.12-${KAFKA_CONNECTOR_VERSION}.jar" \
      "org/apache/spark/spark-token-provider-kafka-0-10_2.12/${KAFKA_CONNECTOR_VERSION}/spark-token-provider-kafka-0-10_2.12-${KAFKA_CONNECTOR_VERSION}.jar" \
      "org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"; do \
      f="/opt/spark/jars/$(basename "$jar")"; \
      curl -fsSL "${MAVEN_MIRROR}/$jar" -o "$f"; \
      echo "$(curl -fsSL "${MAVEN_MIRROR}/$jar.sha1" | tr -d ' \n\r' | cut -c1-40)  $f" | sha1sum -c -; \
    done

COPY requirements-node.txt /tmp/requirements-node.txt
RUN pip3 install "torch==${TORCH_VERSION}" --index-url https://download.pytorch.org/whl/cpu \
 && pip3 install -r /tmp/requirements-node.txt

# write_result gọi git; repo mount từ Windows có chủ sở hữu khác nên cần safe.directory.
RUN git config --system --add safe.directory '*'

COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/entrypoint.sh && chmod +x /usr/local/bin/entrypoint.sh

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["tools"]
