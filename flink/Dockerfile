# 1) Compilation et tests du connecteur Redis
FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY connector-redis/pom.xml .
RUN mvn -q -B dependency:go-offline
COPY connector-redis/src ./src
RUN mvn -q -B package

# 2) Image Flink avec les connecteurs
FROM flink:1.20.0-scala_2.12-java17
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/flink/lib \
 && wget -q ${MAVEN}/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar \
 && wget -q ${MAVEN}/org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar \
 && wget -q ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
 && chown flink:flink /opt/flink/lib/*.jar
COPY --from=build --chown=flink:flink /src/target/flink-connector-redis-lookup-1.0.0.jar /opt/flink/lib/
COPY --chown=flink:flink flink/sql /opt/sql
COPY --chown=flink:flink flink/submit.sh /opt/submit.sh
RUN mkdir -p /opt/flink/checkpoints /opt/flink/savepoints && chown -R flink:flink /opt/flink/checkpoints /opt/flink/savepoints
