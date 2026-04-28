FROM apache/airflow:2.8.1

USER root

RUN apt-get update && apt-get install -y \
    curl \
    procps \
    openjdk-17-jdk-headless

RUN curl -O https://archive.apache.org/dist/spark/spark-3.5.5/spark-3.5.5-bin-hadoop3.tgz && \
    tar -xzf spark-3.5.5-bin-hadoop3.tgz && \
    mv spark-3.5.5-bin-hadoop3 /opt/spark && \
    rm spark-3.5.5-bin-hadoop3.tgz

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:/opt/spark/bin:$JAVA_HOME/bin

USER airflow