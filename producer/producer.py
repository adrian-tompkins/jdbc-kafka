import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("TOPIC", "events.orders")
INTERVAL_SECONDS = float(os.environ.get("INTERVAL_SECONDS", "1.0"))

# Schema-aware JSON so Kafka Connect's JsonConverter (schemas.enable=true)
# hands the Debezium JDBC sink typed fields it can map to JDBC types.
VALUE_SCHEMA = {
    "type": "struct",
    "name": "demo.orders.Value",
    "optional": False,
    "fields": [
        {"type": "int64", "optional": False, "field": "id"},
        {"type": "string", "optional": False, "field": "customer"},
        {"type": "string", "optional": False, "field": "product"},
        {"type": "int32", "optional": False, "field": "quantity"},
        {"type": "double", "optional": False, "field": "price"},
        {"type": "string", "optional": False, "field": "created_at"},
    ],
}

CUSTOMERS = ["Alice", "Bob", "Carol", "Dan", "Eve", "Frank", "Grace"]
PRODUCTS = ["Widget", "Gadget", "Sprocket", "Gizmo", "Doohickey"]


def connect_producer():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8"),
                acks="all",
                linger_ms=50,
            )
        except NoBrokersAvailable:
            print(f"Kafka not ready at {BOOTSTRAP}, retrying in 3s...", flush=True)
            time.sleep(3)


def main():
    producer = connect_producer()
    print(f"Producing to {BOOTSTRAP} topic={TOPIC} every {INTERVAL_SECONDS}s", flush=True)

    order_id = 1
    while True:
        payload = {
            "id": order_id,
            "customer": random.choice(CUSTOMERS),
            "product": random.choice(PRODUCTS),
            "quantity": random.randint(1, 10),
            "price": round(random.uniform(5.0, 250.0), 2),
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        message = {"schema": VALUE_SCHEMA, "payload": payload}
        producer.send(TOPIC, key=order_id, value=message)
        print(f"-> {payload}", flush=True)
        order_id += 1
        time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
