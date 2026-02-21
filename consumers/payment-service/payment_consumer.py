import json
import os

from kafka import KafkaConsumer, KafkaProducer


def get_env(name: str, default: str) -> str:
    return os.environ.get(name, default)


KAFKA_BROKER = get_env("KAFKA_BROKER", "kafka:9092")
ORDERS_TOPIC = get_env("ORDERS_TOPIC", "orders")
PAYMENTS_TOPIC = get_env("PAYMENTS_TOPIC", "payments")

# Optional Kafka security (for Confluent Cloud)
KAFKA_SECURITY_PROTOCOL = get_env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")  # SASL_SSL for Confluent
KAFKA_SASL_MECHANISM = get_env("KAFKA_SASL_MECHANISM", "")                 # PLAIN
KAFKA_USERNAME = get_env("KAFKA_USERNAME", "")                             # API key
KAFKA_PASSWORD = get_env("KAFKA_PASSWORD", "")                             # API secret


def kafka_security_kwargs() -> dict:
    """
    Returns security kwargs for kafka-python.
    Works for local PLAINTEXT and Confluent Cloud (SASL_SSL/PLAIN).
    """
    if KAFKA_SECURITY_PROTOCOL and KAFKA_SECURITY_PROTOCOL != "PLAINTEXT":
        return {
            "security_protocol": KAFKA_SECURITY_PROTOCOL,
            "sasl_mechanism": KAFKA_SASL_MECHANISM,
            "sasl_plain_username": KAFKA_USERNAME,
            "sasl_plain_password": KAFKA_PASSWORD,
        }
    return {}


def create_consumer() -> KafkaConsumer:
    consumer = KafkaConsumer(
        ORDERS_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id="payment-service-group",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: int(k.decode("utf-8")) if k else None,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        **kafka_security_kwargs(),
    )
    auth_mode = (
        "PLAINTEXT"
        if KAFKA_SECURITY_PROTOCOL == "PLAINTEXT"
        else f"{KAFKA_SECURITY_PROTOCOL}/{KAFKA_SASL_MECHANISM}"
    )
    print(f"[payment-service] Connected consumer to Kafka at {KAFKA_BROKER} (auth={auth_mode}), topic '{ORDERS_TOPIC}'")
    return consumer


def create_producer() -> KafkaProducer:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=50,
        **kafka_security_kwargs(),
    )
    auth_mode = (
        "PLAINTEXT"
        if KAFKA_SECURITY_PROTOCOL == "PLAINTEXT"
        else f"{KAFKA_SECURITY_PROTOCOL}/{KAFKA_SASL_MECHANISM}"
    )
    print(f"[payment-service] Connected producer to Kafka at {KAFKA_BROKER} (auth={auth_mode}), topic '{PAYMENTS_TOPIC}'")
    return producer


def main():
    consumer = create_consumer()
    producer = create_producer()

    for message in consumer:
        order = message.value
        key = message.key

        print(f"[payment-service] Received order: key={key}, value={order}")

        if order.get("status") == "NEW":
            print(
                f"[payment-service] Processing payment for order {order.get('order_id')} "
                f"amount={order.get('amount')} {order.get('currency')}"
            )

            payment_event = {
                "order_id": order.get("order_id"),
                "customer_id": order.get("customer_id"),
                "amount": order.get("amount"),
                "currency": order.get("currency"),
                "status": "PAID",
            }

            producer.send(PAYMENTS_TOPIC, key=payment_event["order_id"], value=payment_event)
            producer.flush()
            print(f"[payment-service] Payment successful, event sent: {payment_event}")
        else:
            print(f"[payment-service] Skipping order {order.get('order_id')} with status={order.get('status')}")


if __name__ == "__main__":
    main()
