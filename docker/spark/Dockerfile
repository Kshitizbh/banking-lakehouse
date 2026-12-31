# Spark 4.1.4 with the two Iceberg jars baked in
FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu

ARG ICEBERG_VERSION=1.12.0


USER root
# Iceberg for Spark 4.1 (Scala 2.13), and the AWS/S3 client Iceberg uses to talk to SeaweedFS
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/
# S3A connector for reading raw files from landing.
# hadoop-aws MUST match the Hadoop inside Spark (3.4.2); the SDK version is the one Hadoop 3.4.2 pins.
ARG HADOOP_VERSION=3.4.2
ARG AWS_SDK_VERSION=2.29.52
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_VERSION}/bundle-${AWS_SDK_VERSION}.jar /opt/spark/jars/
USER 185