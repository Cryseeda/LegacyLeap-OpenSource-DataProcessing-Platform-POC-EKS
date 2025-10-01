ARG SPARK_IMAGE=ghcr.io/kubedai/spark-history-server:aws-latest
FROM ${SPARK_IMAGE}

# Switch to user root so we can add additional jars and configuration files.
USER root

# Setup for the Prometheus JMX exporter.
ENV DATAFLINT_VERSION=0.6.0
ADD https://repo1.maven.org/maven2/io/dataflint/spark_2.12/$DATAFLINT_VERSION/spark_2.12-$DATAFLINT_VERSION.jar /opt/spark/jars
RUN chmod 644 /opt/spark/jars/spark_2.12-$DATAFLINT_VERSION.jar