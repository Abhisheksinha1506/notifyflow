FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Default command; override per service in docker-compose.
CMD ["python", "-m", "services.ingestion.main"]
