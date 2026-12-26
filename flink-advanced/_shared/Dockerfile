FROM maven:3.9.11-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -B -ntp package

FROM flink:2.3.1-java17
# Image chạy bằng user flink, nên cần root để tạo thư mục ở gốc filesystem rồi trả lại user flink.
USER root
RUN mkdir -p /flink-state/checkpoints /flink-state/savepoints \
    && chown -R flink:flink /flink-state
USER flink
COPY --from=build /build/target/flink-advanced-labs.jar /opt/flink/usrlib/flink-advanced-labs.jar
