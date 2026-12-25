FROM python:3.12-slim-trixie

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Spark's Kafka connector, has to be the same version as pyspark
ARG MAVEN=https://repo1.maven.org/maven2/org/apache
ADD $MAVEN/spark/spark-sql-kafka-0-10_2.13/4.3.0/spark-sql-kafka-0-10_2.13-4.3.0.jar \
    $MAVEN/spark/spark-token-provider-kafka-0-10_2.13/4.3.0/spark-token-provider-kafka-0-10_2.13-4.3.0.jar \
    $MAVEN/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar \
    $MAVEN/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar \
    /usr/local/lib/python3.12/site-packages/pyspark/jars/
