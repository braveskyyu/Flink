# Flink image for the examples: Flink 1.20 plus the Kafka and MongoDB SQL connectors
FROM flink:1.20.2-scala_2.12-java11

ADD --chown=flink:flink \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-mongodb/2.0.0-1.20.0/flink-sql-connector-mongodb-2.0.0-1.20.0.jar \
    /opt/flink/lib/
