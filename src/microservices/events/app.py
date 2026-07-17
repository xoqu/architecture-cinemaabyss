import json
import logging
import os
import threading
import time
import uuid
from datetime import datetime, timezone

from flask import Flask, jsonify, request
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
TOPICS = {
    "movie": "movie-events",
    "user": "user-events",
    "payment": "payment-events",
}

producer: KafkaProducer | None = None


def create_producer(max_retries: int = 30, delay: int = 2) -> KafkaProducer:
    for attempt in range(1, max_retries + 1):
        try:
            kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKERS.split(","),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda key: key.encode("utf-8") if key else None,
            )
            kafka_producer.partitions_for(TOPICS["movie"])
            logger.info("Connected to Kafka at %s", KAFKA_BROKERS)
            return kafka_producer
        except (NoBrokersAvailable, Exception) as exc:
            logger.warning("Kafka not ready (attempt %s/%s): %s", attempt, max_retries, exc)
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to Kafka at {KAFKA_BROKERS}")


def start_consumer() -> None:
    def consume() -> None:
        while True:
            try:
                consumer = KafkaConsumer(
                    *TOPICS.values(),
                    bootstrap_servers=KAFKA_BROKERS.split(","),
                    value_deserializer=lambda message: json.loads(message.decode("utf-8")),
                    auto_offset_reset="earliest",
                    group_id="events-service-group",
                    enable_auto_commit=True,
                )
                logger.info("Consumer subscribed to topics: %s", list(TOPICS.values()))

                for message in consumer:
                    logger.info(
                        "Consumed event: topic=%s partition=%s offset=%s payload=%s",
                        message.topic,
                        message.partition,
                        message.offset,
                        json.dumps(message.value, ensure_ascii=False),
                    )
            except Exception as exc:
                logger.error("Consumer error: %s. Retrying in 5 seconds...", exc)
                time.sleep(5)

    thread = threading.Thread(target=consume, daemon=True)
    thread.start()


def build_event(event_type: str, payload: dict) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "payload": payload,
    }


def publish_event(event_type: str, payload: dict) -> dict:
    topic = TOPICS[event_type]
    event = build_event(event_type, payload)
    metadata = producer.send(topic, key=event["id"], value=event).get(timeout=10)
    logger.info(
        "Published event: topic=%s id=%s partition=%s offset=%s",
        topic,
        event["id"],
        metadata.partition,
        metadata.offset,
    )
    return {
        "status": "success",
        "partition": metadata.partition,
        "offset": metadata.offset,
        "event": event,
    }


def init_kafka() -> None:
    global producer
    producer = create_producer()
    start_consumer()


@app.route("/api/events/health", methods=["GET"])
def health():
    return jsonify({"status": True})


@app.route("/api/events/movie", methods=["POST"])
def create_movie_event():
    payload = request.get_json(silent=True)
    if not payload:
        return jsonify({"error": "Invalid request body"}), 400
    return jsonify(publish_event("movie", payload)), 201


@app.route("/api/events/user", methods=["POST"])
def create_user_event():
    payload = request.get_json(silent=True)
    if not payload:
        return jsonify({"error": "Invalid request body"}), 400
    return jsonify(publish_event("user", payload)), 201


@app.route("/api/events/payment", methods=["POST"])
def create_payment_event():
    payload = request.get_json(silent=True)
    if not payload:
        return jsonify({"error": "Invalid request body"}), 400
    return jsonify(publish_event("payment", payload)), 201


init_kafka()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8082"))
    app.run(host="0.0.0.0", port=port)
