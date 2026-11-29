FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN python -m venv /opt/venv && /opt/venv/bin/pip install --disable-pip-version-check --no-cache-dir -r requirements.txt && mkdir /state && chown 10001:10001 /state
ENV PATH=/opt/venv/bin:$PATH
COPY worker.py outbox.py .
USER 10001:10001
ENTRYPOINT ["python", "worker.py"]
