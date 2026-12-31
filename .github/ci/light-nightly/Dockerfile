# The Ubuntu-built wheel needs a recent glibc.
FROM python:3.11-slim-trixie AS core

ENV PYTHONUNBUFFERED=1 \
    PATHWAY_THREADS=1 \
    OMP_NUM_THREADS=1 \
    OPENBLAS_NUM_THREADS=1

RUN apt-get update && apt-get install -y --no-install-recommends libmagic1t64 libpq5 \
    && rm -rf /var/lib/apt/lists/*

RUN --mount=type=bind,target=/wheels \
    pip install --no-cache-dir uv \
    && set -- /wheels/pathway-*.whl && test "$#" -eq 1 \
    && uv pip install --system --no-cache "${1}[tests-core]"

WORKDIR /tests

FROM core AS iceberg
# The merge-on-read tests construct manifests using PyIceberg's internal API.
RUN uv pip install --system --no-cache 'pyiceberg==0.9.1'
