import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


def get_env(name: str, default: str) -> str:
    return os.environ.get(name, default)


# --- Kafka / topic config (works for local PLAINTEXT and Confluent Cloud SASL_SSL) ---
KAFKA_BROKER = get_env("KAFKA_BROKER", "kafka:9092")
ORDERS_TOPIC = get_env("ORDERS_TOPIC", "orders")
INTERVAL_SECONDS = float(get_env("ORDER_PRODUCER_INTERVAL_SECONDS", "3"))

# Security (optional; for Confluent Cloud set these env vars)
KAFKA_SECURITY_PROTOCOL = get_env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")  # e.g. SASL_SSL
KAFKA_SASL_MECHANISM = get_env("KAFKA_SASL_MECHANISM", "")                 # e.g. PLAIN
KAFKA_USERNAME = get_env("KAFKA_USERNAME", "")                             # Confluent API key
KAFKA_PASSWORD = get_env("KAFKA_PASSWORD", "")                             # Confluent API secret


def create_producer() -> KafkaProducer:
    kwargs = dict(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=50,
    )

    # Enable SASL/SSL only if requested
    if KAFKA_SECURITY_PROTOCOL and KAFKA_SECURITY_PROTOCOL != "PLAINTEXT":
        kwargs.update(
            security_protocol=KAFKA_SECURITY_PROTOCOL,
            sasl_mechanism=KAFKA_SASL_MECHANISM,
            sasl_plain_username=KAFKA_USERNAME,
            sasl_plain_password=KAFKA_PASSWORD,
        )

    producer = KafkaProducer(**kwargs)

    auth_mode = (
        "PLAINTEXT"
        if KAFKA_SECURITY_PROTOCOL == "PLAINTEXT"
        else f"{KAFKA_SECURITY_PROTOCOL}/{KAFKA_SASL_MECHANISM}"
    )
    print(
        f"[order-producer] Connected to Kafka at {KAFKA_BROKER} "
        f"(auth={auth_mode}), topic='{ORDERS_TOPIC}'"
    )
    return producer


def random_country() -> str:
    countries = ["US", "CA", "GB", "DE", "FR", "RU", "BR", "AU", "IN"]
    return random.choice(countries)


def random_currency() -> str:
    return "USD"


def random_customer_id() -> int:
    return random.randint(1000, 9999)


def random_amount() -> float:
    return round(random.uniform(10, 600), 2)


def random_source() -> str:
    return random.choice(["web", "mobile", "api"])


def generate_order(order_id: int) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    return {
        "order_id": order_id,
        "customer_id": random_customer_id(),
        "amount": random_amount(),
        "currency": random_currency(),
        "country": random_country(),
        "status": "NEW",
        "created_at": now,
        "source": random_source(),
    }


def main():
    producer = create_producer()
    order_id = 1

    while True:
        order = generate_order(order_id)

        # send() is async; flush() forces immediate delivery (simple for learning)
        producer.send(ORDERS_TOPIC, key=order["order_id"], value=order)
        producer.flush()

        print(f"[order-producer] Sent order: {order}")
        order_id += 1
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
