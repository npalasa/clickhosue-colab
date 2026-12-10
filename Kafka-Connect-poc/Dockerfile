FROM confluentinc/cp-kafka-connect:7.7.1

USER root
RUN confluent-hub install --no-prompt clickhouse/clickhouse-kafka-connect:latest
USER appuser
