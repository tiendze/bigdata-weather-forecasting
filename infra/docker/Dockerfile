# Image duy nhất cho mọi vai trò: namenode, datanode, spark-master, spark-worker, history, tools.
# Vai trò chọn bằng đối số của entrypoint. Phiên bản được ghim ở đây (NFR-1).
# Build (từ thư mục gốc repo):
#   docker build -t bdwf-node:0.1 -f infra/docker/Dockerfile infra/docker
FROM eclipse-temurin:11-jdk-jammy

ARG HADOOP_VERSION=3.4.1
ARG SPARK_VERSION=3.5.3
ARG TORCH_VERSION=2.5.1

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

# Hadoop và Spark từ kho lưu trữ chính thức của Apache (bản Spark build sẵn cho Hadoop 3).
RUN curl -fsSL "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
      | tar -xz -C /opt \
 && mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop \
 && curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
      | tar -xz -C /opt \
 && mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" /opt/spark

COPY requirements-node.txt /tmp/requirements-node.txt
RUN pip3 install "torch==${TORCH_VERSION}" --index-url https://download.pytorch.org/whl/cpu \
 && pip3 install -r /tmp/requirements-node.txt

# write_result gọi git; repo mount từ Windows có chủ sở hữu khác nên cần safe.directory.
RUN git config --system --add safe.directory '*'

COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/entrypoint.sh && chmod +x /usr/local/bin/entrypoint.sh

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["tools"]
