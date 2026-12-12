FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace/01-ingestion-kafka \
    RUNNING_IN_DOCKER=true \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /workspace/01-ingestion-kafka

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --prefer-binary --default-timeout=120 --retries 10 -r /tmp/requirements.txt && rm -f /tmp/requirements.txt

CMD ["sleep", "infinity"]
