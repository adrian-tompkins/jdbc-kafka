FROM python:3.11-slim

WORKDIR /app

# Corp /etc/hosts blocks pypi.org; use the internal proxy.
RUN pip install --no-cache-dir \
      --index-url https://pypi-proxy.cloud.databricks.com/simple/ \
      requests==2.32.3

COPY merger.py /app/merger.py

CMD ["python", "-u", "/app/merger.py"]
