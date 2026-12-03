# Build from the repo root so auditor/audit_core.py can be shared:
#   docker compose build   (compose sets context: .. / dockerfile: gpu-auditor/Dockerfile)
FROM python:3.12-slim
WORKDIR /app
COPY gpu-auditor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# docker CLI only — `docker exec <challenge> tig-verifier ...` over the mounted
# socket. This container never runs tig-runtime and never re-solves a nonce.
RUN apt-get update \
    && (apt-get install -y --no-install-recommends docker-cli \
        || apt-get install -y --no-install-recommends docker.io) \
    && command -v docker \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
COPY auditor/audit_core.py gpu-auditor/worker.py ./
CMD ["python", "-u", "worker.py"]
