FROM python:3.11.18-slim-bookworm@sha256:e8c69d86735f6df3efa06b324694fe51f0422785f83a3bd463052636c2421944

ARG GCS_CONNECTOR_VERSION=2.2.25
ARG GCS_CONNECTOR_SHA256=a24d5c385b4a4879ccd47c627d4860d7fcd9f7a21f2bda3c262b14193108a92f

ENV DEBIAN_FRONTEND=noninteractive \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PATH="/usr/lib/jvm/java-17-openjdk-amd64/bin:${PATH}" \
    PYSPARK_PYTHON=python \
    PYSPARK_DRIVER_PYTHON=python \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SPARK_CLASSPATH=/opt/spark/jars/gcs-connector-hadoop3-2.2.25-shaded.jar

RUN apt-get update \
    && apt-get install --no-install-recommends -y openjdk-17-jre-headless ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements-runtime.txt /tmp/requirements-runtime.txt
RUN python -m pip install --no-cache-dir --disable-pip-version-check -r /tmp/requirements-runtime.txt \
    && rm /tmp/requirements-runtime.txt

RUN set -eux; \
    install -d /opt/spark/jars; \
    jar="/opt/spark/jars/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}-shaded.jar"; \
    url="https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/hadoop3-${GCS_CONNECTOR_VERSION}/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}-shaded.jar"; \
    curl --fail --location --show-error --connect-timeout 10 --max-time 180 --retry 3 --retry-max-time 240 "$url" --output "$jar"; \
    echo "${GCS_CONNECTOR_SHA256}  ${jar}" | sha256sum --check -; \
    test -s "$jar"

WORKDIR /workspace
ENV PYTHONPATH=/workspace/src
