import json
import os
import random
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer
from prometheus_client import Counter, start_http_server

COUNTRIES = ["VN", "SG", "TH", "US"]
MERCHANTS = [f"merchant_{index:02d}" for index in range(1, 21)]
ACCOUNTS = [f"acct_{index:03d}" for index in range(1, 101)]
CARDS = [f"card_{index:03d}" for index in range(1, 121)]
PRODUCED = Counter("fraud_producer_events_total", "Events sent to Kafka", ["kind"])


def payment(account: str, card: str, amount: float) -> dict:
    return {
        "event_id": str(uuid4()),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "account_id": account,
        "card_id": card,
        "amount": round(amount, 2),
        "currency": "USD",
        "merchant_id": random.choice(MERCHANTS),
        "country": random.choice(COUNTRIES),
        "ip_address": f"203.0.113.{random.randint(1, 254)}",
    }


def normal_payment() -> dict:
    account_index = random.randrange(len(ACCOUNTS))
    return payment(
        ACCOUNTS[account_index],
        CARDS[account_index],
        random.lognormvariate(3.5, 0.7),
    )


def fraud_scenario(sequence: int) -> list[dict]:
    card = f"fraud_card_{sequence}"
    if sequence % 2 == 0:
        return [
            payment("fraudster", card, 1.0),
            payment("fraudster", card, 3500.0),
        ]
    return [
        payment(f"synthetic_{index}", card, 20 + index)
        for index in range(3)
    ]


def main() -> None:
    start_http_server(int(os.getenv("METRICS_PORT", "8000")))
    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        "client.id": "payment-generator",
        "enable.idempotence": True,
    })
    topic = os.getenv("PAYMENT_TOPIC", "payments")
    rate = float(os.getenv("EVENTS_PER_SECOND", "5"))
    scenario_every = int(os.getenv("FRAUD_SCENARIO_EVERY", "30"))
    sent = 0
    scenario = 0

    while True:
        events = [normal_payment()]
        sent += 1
        if sent % scenario_every == 0:
            events.extend(fraud_scenario(scenario))
            scenario += 1
        for event in events:
            producer.produce(
                topic,
                key=event["card_id"],
                value=json.dumps(event),
            )
            kind = "synthetic" if event["card_id"].startswith("fraud_") else "normal"
            PRODUCED.labels(kind).inc()
        producer.poll(0)
        time.sleep(1 / rate)


if __name__ == "__main__":
    main()
