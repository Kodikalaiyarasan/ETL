FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=6065

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config/ ./config/
COPY sql/ ./sql/
COPY src/ ./src/
COPY data/raw/ ./data/raw/

RUN mkdir -p /app/data/uploads /app/reports && python -m src.cli run

EXPOSE 6065

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:6065/api/catalog', timeout=3)" || exit 1

CMD ["python", "-m", "src.ui", "--host", "0.0.0.0", "--port", "6065"]

