FROM python:3.12-slim

WORKDIR /app

COPY backend/requirements.txt /app/requirements.txt
RUN pip install --default-timeout=60 --no-cache-dir -r /app/requirements.txt

RUN groupadd --gid 10001 queuelab && \
    useradd --uid 10001 --gid queuelab --create-home queuelab

COPY --chown=queuelab:queuelab backend /app

USER queuelab

ENV PYTHONPATH=/app
EXPOSE 8100
