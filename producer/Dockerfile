FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY traffic_producer.py ./traffic_producer.py

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
    KAFKA_TOPIC=traffic \
    SEND_INTERVAL_SECONDS=0.5

CMD ["python", "traffic_producer.py"]
