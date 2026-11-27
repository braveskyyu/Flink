# Builds the UDF jar without installing Java or Maven locally.
# Run from the examples folder (after "docker compose up -d --build", which creates the Flink image used below):
#   docker build --output "type=local,dest=04. Manipulating & Enriching/06-udf/udf/target" "04. Manipulating & Enriching/06-udf/udf"
# Result: 04. Manipulating & Enriching/06-udf/udf/target/mask-udf.jar

# Flink's own jars provide the UDF API (ScalarFunction) for compiling
FROM flink-sql-examples/flink:1.20.2 AS flink

FROM eclipse-temurin:11-jdk AS build
COPY --from=flink /opt/flink/lib/ /flink-lib/
COPY src/ /src/
RUN mkdir /classes \
 && javac -cp "/flink-lib/*" -d /classes $(find /src -name "*.java") \
 && jar cf /mask-udf.jar -C /classes .

# Export only the jar
FROM scratch
COPY --from=build /mask-udf.jar /
