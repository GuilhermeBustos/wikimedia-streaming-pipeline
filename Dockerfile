# Single app image for the producer, the Spark pipeline and JupyterLab.
# Every base image here publishes linux/amd64 and linux/arm64, so this builds on both.
FROM python:3.14-slim-trixie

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
