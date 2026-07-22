# Build stage: Java 8 + Maven (Cassandra 3.11 compatibility)
FROM maven:3.8-eclipse-temurin-8 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -B -q dependency:go-offline || true
COPY src ./src
RUN mvn -B -q clean package -DskipTests
# Rename to a stable name
RUN cp target/spark-cassandra-sstable-*.jar /spark-cassandra-sstable.jar
