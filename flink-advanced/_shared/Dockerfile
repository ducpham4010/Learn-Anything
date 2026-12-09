FROM maven:3.9.11-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -B -ntp package

FROM flink:1.20.6-java17
RUN mkdir -p /flink-state/checkpoints /flink-state/savepoints \
    && chown -R flink:flink /flink-state
COPY --from=build /build/target/flink-advanced-labs.jar /opt/flink/usrlib/flink-advanced-labs.jar
