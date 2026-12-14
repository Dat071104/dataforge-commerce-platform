ARG CONNECT_BASE_IMAGE=confluentinc/cp-kafka-connect:7.9.11.amd64@sha256:82ef611a6547fd513cb52891326c3d5a8a5e30c8ea511e71f9813c93ad98482f
FROM ${CONNECT_BASE_IMAGE}

ARG DEBEZIUM_VERSION=3.1.3.Final
ARG DEBEZIUM_PLUGIN_SHA256=2ed3f0b1dd3ee3b1180cc975e0464b675cca5f972db6a9ae3a75f5376874f652

USER root
COPY cache/ /tmp/debezium-cache/
RUN set -eux; \
    archive="/tmp/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz"; \
    url="https://repo.maven.apache.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz"; \
    if test -f "/tmp/debezium-cache/$(basename "$archive")"; then cp "/tmp/debezium-cache/$(basename "$archive")" "$archive"; else curl --fail --location --silent --show-error --connect-timeout 10 --max-time 120 --retry 3 --retry-max-time 180 "$url" --output "$archive"; fi; \
    echo "${DEBEZIUM_PLUGIN_SHA256}  ${archive}" | sha256sum --check -; \
    install -d /usr/share/confluent-hub-components/debezium-postgres; \
    tar -xzf "$archive" --directory /usr/share/confluent-hub-components/debezium-postgres --strip-components=1; \
    test -s "/usr/share/confluent-hub-components/debezium-postgres/debezium-connector-postgres-${DEBEZIUM_VERSION}.jar"; \
    rm -rf "$archive" /tmp/debezium-cache
USER appuser
