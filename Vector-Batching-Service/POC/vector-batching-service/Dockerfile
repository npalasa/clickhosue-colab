FROM timberio/vector:latest-alpine

WORKDIR /etc/vector

COPY vector-service.yaml /etc/vector/vector.yaml

# Default runtime configuration (overridden directly by Kubernetes env/envFrom or Docker Compose)
ENV CLUSTER_GROUP=default \
    KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
    KAFKA_TOPIC_REGEX='^[^.]+\..+_click_house$' \
    KAFKA_AUTO_OFFSET_RESET=earliest \
    CLICKHOUSE_ENDPOINT=http://host.docker.internal:8123 \
    CLICKHOUSE_TABLE_SUFFIX="" \
    CLICKHOUSE_USER=default \
    VECTOR_LOG=debug \
    VECTOR_DANGEROUSLY_ALLOW_ENV_VAR_INTERPOLATION=true

# Validate configuration syntax & topology at image build time
RUN vector validate --no-environment /etc/vector/vector.yaml

EXPOSE 8686

ENTRYPOINT ["vector", "--config", "/etc/vector/vector.yaml"]
