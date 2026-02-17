# Dockerfile (optional — for containerized deployment)
FROM python:3.12-slim

WORKDIR /app

# Install dependencies first (layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py .

# Create data directory
RUN mkdir -p /app/data_chunks

# Non-root user for security
RUN useradd --create-home appuser && chown -R appuser:appuser /app
USER appuser

EXPOSE 10000

# Use gunicorn for production with memory-optimized settings
CMD ["gunicorn", "worker:app", \
     "--bind", "0.0.0.0:10000", \
     "--workers", "2", \
     "--worker-class", "gthread", \
     "--threads", "2", \
     "--max-requests", "1000", \
     "--max-requests-jitter", "50", \
     "--timeout", "120", \
     "--keep-alive", "5", \
     "--log-level", "info"]