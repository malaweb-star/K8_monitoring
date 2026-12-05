FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY k8s_telemetry_monitor.py .

# Run as an unprivileged user (matches the pod securityContext)
USER 65532:65532
ENTRYPOINT ["python", "/app/k8s_telemetry_monitor.py"]
