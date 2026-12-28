# Kafka Connect with only the Debezium Postgres connector, and the Avro converter most people use with it.
FROM confluentinc/cp-kafka-connect-base:8.3.0 AS confluent

FROM apache/kafka:4.1.1
ARG DEBEZIUM_VERSION=3.8.0.Final
USER root
RUN mkdir -p /plugins && cd /plugins \
 && base="https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
 && wget -q -O plugin.tar.gz "$base" \
 && echo "$(wget -q -O - "$base.sha1")  plugin.tar.gz" | sha1sum -c - \
 && tar xzf plugin.tar.gz && rm plugin.tar.gz
COPY --from=confluent /usr/share/java/kafka-serde-tools /plugins/avro
COPY connect.properties /etc/connect.properties
USER appuser
CMD ["/opt/kafka/bin/connect-distributed.sh", "/etc/connect.properties"]
