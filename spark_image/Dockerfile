ARG SPARK_IMAGE=docker.io/spark:3.4.1
FROM ${SPARK_IMAGE}

# Switch to user root so we can add additional jars and configuration files.
USER root

# Setup for the Prometheus JMX exporter.
ENV JMX_EXPORTER_AGENT_VERSION=1.1.0
ADD https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_AGENT_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_AGENT_VERSION}.jar /opt/spark/jars
RUN chmod 644 /opt/spark/jars/jmx_prometheus_javaagent-${JMX_EXPORTER_AGENT_VERSION}.jar

# Add GCS connector for Spark 3.4.1
ENV GCS_CONNECTOR_VERSION=2.2.5
ADD https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}.jar

# Add S3 (s3a) support: Hadoop AWS + AWS SDK bundle
ENV HADOOP_AWS_VERSION=3.3.4
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar

ENV AWS_SDK_BUNDLE_VERSION=1.12.262
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar

# Add flight data processing script
COPY flight_data_processing.py /opt/spark/examples/src/main/python/flight_data_processing.py
RUN chmod 644 /opt/spark/examples/src/main/python/flight_data_processing.py

# add flight data processing java jar
COPY flight_data_processing_java/target/flight-data-processing-1.0.0.jar /opt/spark/jars/flight-data-processing-1.0.0.jar
RUN chmod 644 /opt/spark/jars/flight-data-processing-1.0.0.jar

# USER ${spark_uid}