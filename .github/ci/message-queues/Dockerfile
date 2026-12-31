# The wheel is linked on Ubuntu 24.04 and needs a recent glibc.
FROM python:3.11-slim-trixie

ENV PYTHONUNBUFFERED=1 \
    PATHWAY_THREADS=1 \
    OMP_NUM_THREADS=1 \
    OPENBLAS_NUM_THREADS=1

RUN apt-get update && apt-get install -y --no-install-recommends libmagic1t64 libpq5 \
    && rm -rf /var/lib/apt/lists/*

# rstream is imported by the shared broker fixtures.
RUN --mount=type=bind,target=/wheels \
    pip install --no-cache-dir uv \
    && set -- /wheels/pathway-*.whl && test "$#" -eq 1 \
    && uv pip install --system --no-cache "${1}[tests-core]" nats-py paho-mqtt rstream \
        pulsar-client==3.13.0 fastavro cryptography

WORKDIR /tests
