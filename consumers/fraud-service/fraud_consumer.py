import json
import os
from typing import List, Tuple

from kafka import KafkaConsumer


def get_env(name: str, default: str) -> str:
    return os.environ.get(name, default)


KAFKA_BROKER = get_env("KAFKA_BROKER", "kafka:9092")
ORDERS_TOPIC = get_env("ORDERS_TOPIC", "orders")

# Optional Kafka security (for Confluent Cloud)
KAFKA_SECURITY_PROTOCOL = get_env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")  # SASL_SSL for Confluent
KAFKA_SASL_MECHANISM = get_env("KAFKA_SASL_MECHANISM", "")                 # PLAIN
KAFKA_USERNAME = get_env("KAFKA_USERNAME", "")                             # API key
KAFKA_PASSWORD = get_env("KAFKA_PASSWORD", "")                             # API secret

AMOUNT_THRESHOLD = float(get_env("FRAUD_AMOUNT_THRESHOLD", "400"))
RISKY_COUNTRIES_RAW = get_env("FRAUD_RISKY_COUNTRIES", "RU,FR,BR")
RISKY_COUNTRIES: List[str] = [c.strip().upper() for c in RISKY_COUNTRIES_RAW.split(",") if c.strip()]


def create_consumer() -> KafkaConsumer:
    kwargs = dict(
        bootstrap_servers=KAFKA_BROKER,
        group_id="fraud-service-group",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: int(k.decode("utf-8")) if k else None,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    # Enable SASL/SSL only when requested (Confluent Cloud)
    if KAFKA_SECURITY_PROTOCOL and KAFKA_SECURITY_PROTOCOL != "PLAINTEXT":
        kwargs.update(
            security_protocol=KAFKA_SECURITY_PROTOCOL,
            sasl_mechanism=KAFKA_SASL_MECHANISM,
            sasl_plain_username=KAFKA_USERNAME,
            sasl_plain_password=KAFKA_PASSWORD,
        )

    consumer = KafkaConsumer(ORDERS_TOPIC, **kwargs)

    auth_mode = (
        "PLAINTEXT"
        if KAFKA_SECURITY_PROTOCOL == "PLAINTEXT"
        else f"{KAFKA_SECURITY_PROTOCOL}/{KAFKA_SASL_MECHANISM}"
    )
    print(f"[fraud-service] Connected to Kafka at {KAFKA_BROKER} (auth={auth_mode}), topic '{ORDERS_TOPIC}'")
    print(f"[fraud-service] Amount threshold: {AMOUNT_THRESHOLD}, risky countries: {RISKY_COUNTRIES}")
    return consumer


def is_fraud(order: dict) -> Tuple[bool, str]:
    amount = float(order.get("amount", 0) or 0)
    country = str(order.get("country", "") or "").upper()

    if amount >= AMOUNT_THRESHOLD and country in RISKY_COUNTRIES:
        return True, "HIGH_AMOUNT_RISKY_COUNTRY"
    if amount >= AMOUNT_THRESHOLD:
        return True, "HIGH_AMOUNT"
    if country in RISKY_COUNTRIES:
        return True, "RISKY_COUNTRY"

    return False, ""


def main():
    consumer = create_consumer()

    for message in consumer:
        order = message.value
        key = message.key

        print(f"[fraud-service] Received order: key={key}, value={order}")

        flagged, reason = is_fraud(order)
        if flagged:
            alert = {
                "order_id": order.get("order_id"),
                "reason": reason,
                "amount": order.get("amount"),
                "country": order.get("country"),
                "status": "CANCELLED",
            }
            print(f"[fraud-service] FRAUD ALERT: {alert}")
        else:
            print(f"[fraud-service] Order is clean, id={order.get('order_id')}")


if __name__ == "__main__":
    main()
