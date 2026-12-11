# Single app image for the producer, the Spark pipeline and JupyterLab.
# Every base image here publishes linux/amd64 and linux/arm64, so this builds on both.
FROM python:3.14-slim-trixie AS app

# uv, copied from its official multi-arch image (pinned to the version used on the host).
COPY --from=ghcr.io/astral-sh/uv:0.12.22 /uv /uvx /usr/local/bin/

# Spark 4.x runs on Java 17/21. procps provides `ps`, which Spark's launch scripts call.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    # The JDK directory name contains the CPU arch (amd64/arm64); expose a stable path.
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/default-java

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH

WORKDIR /app

# Install third-party dependencies first, so this layer is cached across code changes.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    uv sync --locked --no-dev --no-install-project

# Spark's Kafka source is not bundled with PySpark. Bake its jars (and the two dependencies
# PySpark lacks) into PySpark's own jars folder, so every Spark session, pipeline and notebook
# alike, finds them with no runtime download. Versions must match the PySpark in uv.lock.
ARG SPARK_VERSION=4.3.0
ARG MAVEN=https://repo1.maven.org/maven2
ADD --checksum=sha256:3e458fbf575e8bcdb58f2f3b1a6c51b60e47a75c627f242bc6911fb04de6939b \
    ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/${SPARK_VERSION}/spark-sql-kafka-0-10_2.13-${SPARK_VERSION}.jar \
    /opt/spark-extra-jars/
ADD --checksum=sha256:e36eeca0a3950518567fa8d744e9948880fdc79a478baadad00e305d145d97c9 \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.13-${SPARK_VERSION}.jar \
    /opt/spark-extra-jars/
ADD --checksum=sha256:014b4ef36884478a932641818b080c36a8f8e2e92dc771e800c9d2694f4f83d8 \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar \
    /opt/spark-extra-jars/
ADD --checksum=sha256:f77a5060d6936a9144023584232f9de3f2248f1abfe156e9d31795f18770674f \
    ${MAVEN}/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar \
    /opt/spark-extra-jars/
RUN python -c "import pyspark, sys; v = pyspark.__version__; \
sys.exit(0 if v == '${SPARK_VERSION}' else f'PySpark {v} != SPARK_VERSION ${SPARK_VERSION}: update the Kafka jars')" \
    && cp /opt/spark-extra-jars/*.jar "$(python -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')/jars/"

# Then the project itself.
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev

# The producer is a plain package run with `python -m producer` from /app.
COPY producer ./producer

# Pipeline output (bronze/silver/quarantine/gold/checkpoints); bind-mounted by Compose.
RUN mkdir -p /app/data
ENV DATA_DIR=/app/data

CMD ["python", "-c", "from pipeline.config import load_settings; print(load_settings())"]

# Test image: the app image plus the dev dependencies (pytest) and the tests.
# Build/run with `docker compose run --rm tests`; the default build target stays `app`.
FROM app AS test
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked
COPY tests ./tests
CMD ["pytest"]
