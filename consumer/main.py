import json
import os
from datetime import datetime
from decimal import Decimal, InvalidOperation

import psycopg2
from kafka import KafkaConsumer
from psycopg2 import Error

# Kafka settings for local development.
# The topic name is fixed because the MVP always reads from "transactions".
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "transactions"
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "fraud-consumer-group")

# PostgreSQL settings come from environment variables.
# We require the important values so the app fails clearly if they are missing.
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

# Every message must include these fields before we try to store it.
REQUIRED_FIELDS = {
    "transaction_id",
    "user_id",
    "amount",
    "currency",
    "country",
    "device_type",
    "merchant_category",
    "event_time",
}


def validate_environment() -> None:
    """Stop early if required database environment variables are missing."""
    missing_variables = [
        variable_name
        for variable_name, value in {
            "DB_HOST": DB_HOST,
            "DB_NAME": DB_NAME,
            "DB_USER": DB_USER,
            "DB_PASSWORD": DB_PASSWORD,
        }.items()
        if not value
    ]

    if missing_variables:
        missing_list = ", ".join(missing_variables)
        raise ValueError(
            f"Missing required database environment variables: {missing_list}"
        )


def create_consumer() -> KafkaConsumer:
    """Create one Kafka consumer that reads raw message bytes."""
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )


def create_db_connection():
    """Open a PostgreSQL connection using environment variables."""
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


def parse_json_message(raw_message: bytes) -> dict | None:
    """Decode bytes from Kafka and parse them as JSON safely."""
    try:
        decoded_message = raw_message.decode("utf-8")
        parsed_message = json.loads(decoded_message)
    except UnicodeDecodeError as exc:
        print(f"Skipping message because UTF-8 decoding failed: {exc}")
        return None
    except json.JSONDecodeError as exc:
        print(f"Skipping message because JSON parsing failed: {exc}")
        return None

    if not isinstance(parsed_message, dict):
        print("Skipping message because the JSON payload is not an object.")
        return None

    return parsed_message


def validate_transaction(event: dict) -> dict | None:
    """Validate required fields and convert values into database-friendly types."""
    missing_fields = REQUIRED_FIELDS - event.keys()
    if missing_fields:
        missing_list = ", ".join(sorted(missing_fields))
        print(f"Skipping message because required fields are missing: {missing_list}")
        return None

    try:
        amount = Decimal(str(event["amount"]))
    except (InvalidOperation, TypeError, ValueError):
        print("Skipping message because 'amount' is not a valid number.")
        return None

    # fromisoformat() does not accept a trailing "Z", so we normalize it first.
    event_time_text = str(event["event_time"]).replace("Z", "+00:00")
    try:
        event_time = datetime.fromisoformat(event_time_text)
    except ValueError:
        print("Skipping message because 'event_time' is not a valid ISO timestamp.")
        return None

    return {
        "transaction_id": str(event["transaction_id"]),
        "user_id": str(event["user_id"]),
        "amount": amount,
        "currency": str(event["currency"]),
        "country": str(event["country"]),
        "device_type": str(event["device_type"]),
        "merchant_category": str(event["merchant_category"]),
        "event_time": event_time,
    }


def insert_transaction(connection, transaction: dict) -> None:
    """Insert one transaction into the PostgreSQL transactions table."""
    insert_query = """
        INSERT INTO transactions (
            transaction_id,
            user_id,
            amount,
            currency,
            country,
            device_type,
            merchant_category,
            event_time
        )
        VALUES (
            %(transaction_id)s,
            %(user_id)s,
            %(amount)s,
            %(currency)s,
            %(country)s,
            %(device_type)s,
            %(merchant_category)s,
            %(event_time)s
        )
        ON CONFLICT (transaction_id) DO NOTHING
    """

    with connection.cursor() as cursor:
        cursor.execute(insert_query, transaction)


def is_high_amount(transaction: dict) -> bool:
    """Rule 1: flag very large transactions."""
    return transaction["amount"] > Decimal("2000")


def is_night_time_high_amount(transaction: dict) -> bool:
    """Rule 2: flag large transactions during early UTC hours."""
    event_time = transaction["event_time"]
    return 0 <= event_time.hour < 5 and transaction["amount"] > Decimal("1000")


def build_stateless_fraud_alerts(transaction: dict) -> list[dict]:
    """Create alert records for every stateless fraud rule that matches."""
    alerts = []

    if is_high_amount(transaction):
        alerts.append(
            {
                "transaction_id": transaction["transaction_id"],
                "user_id": transaction["user_id"],
                "rule_name": "HIGH_AMOUNT",
                "risk_level": "high",
                "reason": (
                    f"Transaction amount {transaction['amount']} is greater than 2000."
                ),
            }
        )

    if is_night_time_high_amount(transaction):
        alerts.append(
            {
                "transaction_id": transaction["transaction_id"],
                "user_id": transaction["user_id"],
                "rule_name": "EARLY_UTC_HIGH_AMOUNT",
                "risk_level": "medium",
                "reason": (
                    "Transaction happened between 00:00 and 05:00 UTC "
                    f"with amount {transaction['amount']} greater than 1000."
                ),
            }
        )

    return alerts


def find_recent_transactions_with_different_country(
    connection, transaction: dict
) -> list[tuple]:
    """Find recent transactions for the same user that came from another country."""
    select_query = """
        SELECT transaction_id, country, event_time
        FROM transactions
        WHERE user_id = %(user_id)s
          AND transaction_id <> %(transaction_id)s
          AND event_time >= %(event_time)s - INTERVAL '5 minutes'
          AND event_time <= %(event_time)s
          AND country <> %(country)s
        ORDER BY event_time DESC
    """

    with connection.cursor() as cursor:
        cursor.execute(select_query, transaction)
        return cursor.fetchall()


def build_stateful_fraud_alerts(connection, transaction: dict) -> list[dict]:
    """Create alert records for rules that need recent database history."""
    alerts = []
    recent_transactions = find_recent_transactions_with_different_country(
        connection, transaction
    )

    if recent_transactions:
        previous_transaction_id, previous_country, previous_event_time = recent_transactions[0]
        alerts.append(
            {
                "transaction_id": transaction["transaction_id"],
                "user_id": transaction["user_id"],
                "rule_name": "COUNTRY_CHANGE_WITHIN_5_MINUTES",
                "risk_level": "high",
                "reason": (
                    f"User {transaction['user_id']} had a recent transaction in "
                    f"{previous_country} at {previous_event_time} and now has a "
                    f"transaction in {transaction['country']} within 5 minutes "
                    f"(previous transaction: {previous_transaction_id})."
                ),
            }
        )

    return alerts


def build_all_fraud_alerts(connection, transaction: dict) -> list[dict]:
    """Collect alerts from both stateless and stateful fraud rules."""
    alerts = build_stateless_fraud_alerts(transaction)
    alerts.extend(build_stateful_fraud_alerts(connection, transaction))
    return alerts


def insert_fraud_alert(connection, alert: dict) -> None:
    """Insert one fraud alert into the PostgreSQL fraud_alerts table."""
    insert_query = """
        INSERT INTO fraud_alerts (
            transaction_id,
            user_id,
            rule_name,
            risk_level,
            reason
        )
        VALUES (
            %(transaction_id)s,
            %(user_id)s,
            %(rule_name)s,
            %(risk_level)s,
            %(reason)s
        )
        ON CONFLICT (transaction_id, rule_name) DO NOTHING
    """

    with connection.cursor() as cursor:
        cursor.execute(insert_query, alert)


def main() -> None:
    """Read Kafka events forever, validate them, and save them to PostgreSQL."""
    validate_environment()

    consumer = create_consumer()
    db_connection = create_db_connection()

    print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Connected to PostgreSQL database '{DB_NAME}' on {DB_HOST}:{DB_PORT}")
    print(f"Waiting for messages on topic '{KAFKA_TOPIC}'...")

    try:
        for message in consumer:
            print(f"Received Kafka message at offset {message.offset}")

            event = parse_json_message(message.value)
            if event is None:
                # Commit the offset so one bad message does not block the whole consumer.
                consumer.commit()
                continue

            transaction = validate_transaction(event)
            if transaction is None:
                consumer.commit()
                continue

            try:
                # Every valid transaction is stored, even if it later triggers an alert.
                insert_transaction(db_connection, transaction)

                # Query the database after inserting the current row so stateful rules
                # can compare this transaction with the same user's recent history.
                alerts = build_all_fraud_alerts(db_connection, transaction)
                for alert in alerts:
                    insert_fraud_alert(db_connection, alert)

                db_connection.commit()
                consumer.commit()
                print(
                    "Saved transaction "
                    f"{transaction['transaction_id']} for user {transaction['user_id']}"
                )

                for alert in alerts:
                    print(
                        "Created fraud alert "
                        f"{alert['rule_name']} for transaction {alert['transaction_id']}"
                    )
            except Error as exc:
                # Roll back the failed insert and do not commit the Kafka offset.
                # This lets Kafka retry the same message later.
                db_connection.rollback()
                print(f"Database insert failed, message will be retried: {exc}")
    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
    finally:
        consumer.close()
        db_connection.close()


if __name__ == "__main__":
    main()
