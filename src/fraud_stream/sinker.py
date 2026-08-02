"""Persist Flink output topics to PostgreSQL with idempotent writes."""
import json
import logging
import os

import psycopg
from confluent_kafka import Consumer
from prometheus_client import Counter, Histogram, start_http_server

WRITES = Counter("fraud_sink_writes_total", "Rows written", ["kind"])
FAILURES = Counter("fraud_sink_failures_total", "Failed messages", ["topic"])
LATENCY = Histogram("fraud_sink_write_seconds", "PostgreSQL write latency")
LOGGER = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    start_http_server(int(os.getenv("METRICS_PORT", "8000")))
    enriched_topic = os.getenv("ENRICHED_TOPIC", "payments-enriched")
    alert_topic = os.getenv("ALERT_TOPIC", "fraud-alerts")
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
        "group.id": "postgres-sink-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([enriched_topic, alert_topic])
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        while True:
            message = consumer.poll(1)
            if message is None or message.error():
                continue
            try:
                row = json.loads(message.value())
                with LATENCY.time(), conn.transaction():
                    if message.topic() == enriched_topic:
                        conn.execute(
                            """INSERT INTO transactions
                            (event_id,event_time,account_id,card_id,amount,currency,
                             merchant_id,country,ip_address,is_suspicious)
                            VALUES (%(event_id)s,%(event_time)s,%(account_id)s,%(card_id)s,
                             %(amount)s,%(currency)s,%(merchant_id)s,%(country)s,
                             %(ip_address)s,%(is_suspicious)s)
                            ON CONFLICT (event_id) DO UPDATE
                            SET is_suspicious=EXCLUDED.is_suspicious""",
                            row,
                        )
                        WRITES.labels("transaction").inc()
                    else:
                        conn.execute(
                            """INSERT INTO fraud_alerts(event_id,rule_name,severity,reason)
                            VALUES (%(event_id)s,%(rule_name)s,%(severity)s,%(reason)s)
                            ON CONFLICT (event_id,rule_name) DO NOTHING""",
                            row,
                        )
                        WRITES.labels("alert").inc()
                consumer.commit(message=message, asynchronous=False)
            except Exception:
                conn.rollback()
                FAILURES.labels(message.topic()).inc()
                LOGGER.exception("Sink failed; message will be retried")


if __name__ == "__main__":
    main()
