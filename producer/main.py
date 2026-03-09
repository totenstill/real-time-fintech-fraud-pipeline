import json
import os
import random
import time
import uuid
from datetime import UTC, datetime

from kafka import KafkaProducer

# Kafka connection for local development.
# If the environment variable is missing, we connect to localhost.
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "transactions"

# Small lists of values help us generate realistic-looking events.
CURRENCIES = ["USD", "EUR", "GBP", "TRY"]
COUNTRIES = ["US", "GB", "DE", "TR", "FR"]
DEVICE_TYPES = ["mobile", "web", "tablet"]
MERCHANT_CATEGORIES = [
    "grocery",
    "electronics",
    "travel",
    "fashion",
    "gaming",
    "restaurant",
]

# Keep the user pool intentionally small during local development.
# This makes repeated users much more likely, which helps test the
# 5-minute multi-country fraud rule in the consumer.
TEST_USER_IDS = ["user_1001", "user_1002", "user_1003", "user_1004"]

# Remember the last country used for each test user.
# We use this only to make local stateful-rule demos easier.
LAST_COUNTRY_BY_USER: dict[str, str] = {}


def create_producer() -> KafkaProducer:
    """Create one Kafka producer instance that sends JSON messages."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        retries=3,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def choose_test_country(user_id: str) -> str:
    """Pick a country with a higher chance of changing for repeated users."""
    previous_country = LAST_COUNTRY_BY_USER.get(user_id)

    # For local testing, we usually switch to a different country when the same
    # user appears again. That makes the stateful 5-minute rule easier to trigger.
    if previous_country and random.random() < 0.8:
        available_countries = [
            country for country in COUNTRIES if country != previous_country
        ]
        selected_country = random.choice(available_countries)
    else:
        selected_country = random.choice(COUNTRIES)

    LAST_COUNTRY_BY_USER[user_id] = selected_country
    return selected_country


def generate_transaction() -> dict:
    """Build one fake transaction event for learning and local testing."""
    amount = round(random.uniform(5.0, 2500.0), 2)
    user_id = random.choice(TEST_USER_IDS)

    return {
        "transaction_id": f"txn_{uuid.uuid4().hex[:12]}",
        "user_id": user_id,
        "amount": amount,
        "currency": random.choice(CURRENCIES),
        "country": choose_test_country(user_id),
        "device_type": random.choice(DEVICE_TYPES),
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "event_time": datetime.now(UTC).isoformat(),
    }



def main() -> None:
    producer = create_producer()
    print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Sending synthetic transactions to topic '{TOPIC_NAME}' every 2 seconds...")

    try:
        while True:
            event = generate_transaction()

            # Send the JSON event to Kafka.
            # flush() makes local learning easier because messages are pushed out immediately.
            producer.send(TOPIC_NAME, value=event)
            producer.flush()

            print(f"Sent event: {json.dumps(event)}")
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nProducer stopped by user.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
