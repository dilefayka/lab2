# Один лёгкий образ на оба Python-сервиса (lander и scd-builder) вместо тяжёлого Spark
FROM python:3.12-slim
WORKDIR /app
COPY lander/requirements.txt .
RUN pip install --no-cache-dir --default-timeout=180 --retries 10 -r requirements.txt
COPY lander/lander.py scd/scd_builder.py scd/scd_config.py ./
ENV PYTHONUNBUFFERED=1
