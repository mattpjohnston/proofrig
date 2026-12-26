# Hardened offline OCI runtime image for ProofRig sandboxed grading.
# Compatible with both default non-root execution (UID 10001) and
# engine/sandbox/runtime.py (--user 65534:65534 --network=none --read-only --cap-drop=ALL).

ARG BASE_IMAGE=docker.io/library/python:3.14-slim
FROM ${BASE_IMAGE}

ARG BASE_IMAGE
ARG SOURCE_VERSION=local
ARG SOURCE_REVISION=unknown
ARG SOURCE_CREATED=1970-01-01T00:00:00Z

LABEL org.opencontainers.image.title="ProofRig Offline Grader" \
      org.opencontainers.image.description="Minimal non-root Python 3.14 OCI image for offline ProofRig grading." \
      org.opencontainers.image.source="https://github.com/mattpjohnston/proofrig" \
      org.opencontainers.image.vendor="ProofRig" \
      org.opencontainers.image.version="${SOURCE_VERSION}" \
      org.opencontainers.image.revision="${SOURCE_REVISION}" \
      org.opencontainers.image.created="${SOURCE_CREATED}" \
      org.opencontainers.image.base.name="${BASE_IMAGE}"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONNOUSERSITE=1 \
    HOME=/tmp \
    TMPDIR=/tmp

RUN groupadd --gid 10001 proofrig \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /tmp --shell /usr/sbin/nologin proofrig \
    && mkdir -p /work /tmp \
    && chown 10001:10001 /work \
    && chmod 0755 /work \
    && chmod 1777 /tmp

WORKDIR /work
USER proofrig
CMD ["python3", "--version"]
