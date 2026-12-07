FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir \
    confluent-kafka==2.6.1 \
    yfinance>=0.2.54 \
    python-dotenv>=1.0.1 \
    boto3>=1.35.0 \
    pandas>=2.2.0 \
    pyarrow>=17.0.0

COPY src ./src

CMD ["python", "-m", "src.producer.stock_producer"]
