# Builds the jar with all Table API examples of this folder, without installing Java or Maven locally.
# Run from the examples folder (after "docker compose up -d --build", which creates the Flink image used below):
#   docker build --output "type=local,dest=06. Table API/target" "06. Table API"
# Result: 06. Table API/target/table-api-examples.jar

# Flink's own jars provide the Table API for compiling; the cluster provides them at run time
FROM flink-sql-examples/flink:1.20.2 AS flink

FROM eclipse-temurin:11-jdk AS build
COPY --from=flink /opt/flink/lib/ /flink-lib/
COPY . /src/
RUN mkdir /classes \
 && javac -cp "/flink-lib/*" -d /classes $(find /src -name "*.java") \
 && jar cf /table-api-examples.jar -C /classes .

# Export only the jar
FROM scratch
COPY --from=build /table-api-examples.jar /
