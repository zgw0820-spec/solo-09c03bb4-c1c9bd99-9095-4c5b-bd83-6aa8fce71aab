FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY static ./static

RUN mkdir -p /data && useradd --create-home --uid 10001 drill && chown -R drill:drill /data /app
USER drill

EXPOSE 8080 8081 8082 8443/udp 4433/udp

CMD ["python", "-m", "app.web"]
