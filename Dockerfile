# One image for both services; docker-compose.yml picks the command.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY mock_services ./mock_services
COPY workflow ./workflow
COPY scripts ./scripts

RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8000 8001
# Default: the order workflow. Run with a single worker: orders run as
# in-process tasks, and one process owns resuming them after a restart.
CMD ["uvicorn", "workflow.app:app", "--host", "0.0.0.0", "--port", "8000"]
