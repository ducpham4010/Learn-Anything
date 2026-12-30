FROM apache/flink:2.4.0-java17 AS python-env
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-dev python3-venv gcc g++ \
    && rm -rf /var/lib/apt/lists/*
RUN python3 -m venv /opt/venv
COPY requirements.txt /tmp/requirements.txt
RUN /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
# PyPI có wheel cho Linux x86_64. Trên máy ARM (Apple Silicon), pip tự biên dịch từ mã nguồn, mất vài phút.
RUN /opt/venv/bin/pip install --no-cache-dir --no-deps apache-flink==2.4.0

FROM apache/flink:2.4.0-java17
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 libpython3.12t64 procps \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /flink-state/checkpoints /flink-state/savepoints \
    && chown -R flink:flink /flink-state
COPY --from=python-env /opt/venv /opt/venv
# Connector này phát hành cho Flink 2.3. Chưa có bản cho 2.4, xem README của khóa học.
ADD --chown=flink:flink --chmod=644 \
    --checksum=sha256:08630bfc4bf1e82cf8d65fbdb04a97967216fc44acd4215708f9a5256fd2928a \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar \
    /opt/flink/lib/
ENV PATH="/opt/venv/bin:${PATH}"
USER flink
