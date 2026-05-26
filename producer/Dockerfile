FROM python:3.11-slim

WORKDIR /app

# Databricks corp /etc/hosts blocks pypi.org; use the internal proxy.
RUN pip install --no-cache-dir \
      --index-url https://pypi-proxy.cloud.databricks.com/simple/ \
      kafka-python==2.0.2

COPY producer.py /app/producer.py

CMD ["python", "-u", "/app/producer.py"]
