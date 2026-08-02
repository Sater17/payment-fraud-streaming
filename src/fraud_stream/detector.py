import json
import logging
import os
import signal
from decimal import Decimal

import psycopg
from confluent_kafka import Consumer, KafkaError, Producer
from pydantic import ValidationError

from fraud_stream.engine import FraudEngine, RuleConfig
from fraud_stream.models import Payment

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER = logging.getLogger(__name__)


def config_from_env() -> RuleConfig:
    return RuleConfig(
        high_amount=Decimal(os.getenv("HIGH_AMOUNT", "2000")),
        velocity_count=int(os.getenv("VELOCITY_COUNT", "6")),
        velocity_window_seconds=int(os.getenv("VELOCITY_WINDOW_SECONDS", "60")),
        small_amount=Decimal(os.getenv("SMALL_AMOUNT", "2")),
        large_after_small=Decimal(os.getenv("LARGE_AFTER_SMALL", "1000")),
        pattern_window_seconds=int(os.getenv("PATTERN_WINDOW_SECONDS", "600")),
        shared_account_count=int(os.getenv("SHARED_ACCOUNT_COUNT", "3")),
    )


def persist(conn: psycopg.Connection, payment: Payment, alerts: list) -> bool:
    with conn.transaction():
        inserted = conn.execute(
            """
            INSERT INTO transactions (
                event_id, event_time, account_id, card_id, amount, currency,
                merchant_id, country, ip_address, is_suspicious
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                payment.event_id, payment.event_time, payment.account_id,
                payment.card_id, payment.amount, payment.currency,
                payment.merchant_id, payment.country, payment.ip_address,
                bool(alerts),
            ),
        ).fetchone()
        if not inserted:
            return False
        for alert in alerts:
            conn.execute(
                """
                INSERT INTO fraud_alerts (event_id, rule_name, severity, reason)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (event_id, rule_name) DO NOTHING
                """,
                (payment.event_id, alert.rule_name, alert.severity, alert.reason),
            )
    return True


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    topic = os.getenv("PAYMENT_TOPIC", "payments")
    dlq_topic = os.getenv("DLQ_TOPIC", "payments-dlq")
    consumer = Consumer({
        "bootstrap.servers": brokers,
        "group.id": "fraud-detector-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    dlq = Producer({"bootstrap.servers": brokers})
    engine = FraudEngine(config_from_env())
    running = True

    def stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer.subscribe([topic])

    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        LOGGER.info("Detector consuming topic=%s", topic)
        try:
            while running:
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        LOGGER.error("Kafka error: %s", message.error())
                    continue
                try:
                    payload = json.loads(message.value())
                    payment = Payment.model_validate(payload)
                    alerts = engine.evaluate(payment)
                    if persist(conn, payment, alerts):
                        LOGGER.info(
                            "event=%s amount=%s alerts=%s",
                            payment.event_id,
                            payment.amount,
                            [alert.rule_name for alert in alerts],
                        )
                    consumer.commit(message=message, asynchronous=False)
                except (json.JSONDecodeError, ValidationError) as exc:
                    LOGGER.warning("Invalid event sent to DLQ: %s", exc)
                    dlq.produce(
                        dlq_topic,
                        key=message.key(),
                        value=message.value(),
                        headers={"error": str(exc)[:500]},
                    )
                    dlq.flush(5)
                    consumer.commit(message=message, asynchronous=False)
                except Exception:
                    conn.rollback()
                    LOGGER.exception("Processing failed; offset will not be committed")
        finally:
            consumer.close()
            dlq.flush(5)


if __name__ == "__main__":
    main()
