FROM python:3.11-slim
WORKDIR /app
COPY sdk/python ./sdk/python
COPY demos ./demos
RUN pip install --no-cache-dir ./sdk/python
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "demos.ledger_saga.worker"]
