"""Configurable Kafka load generator for repeatable throughput tests."""
import argparse
import json
import time

from confluent_kafka import Producer
from fraud_stream.producer import normal_payment


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", default="localhost:19092")
    parser.add_argument("--topic", default="payments")
    parser.add_argument("--rate", type=int, default=1000)
    parser.add_argument("--duration", type=int, default=60)
    args = parser.parse_args()
    producer = Producer({
        "bootstrap.servers": args.brokers, "linger.ms": 10,
        "batch.num.messages": 10000, "compression.type": "lz4",
    })
    started = time.monotonic()
    sent = 0
    while time.monotonic() - started < args.duration:
        tick = time.monotonic()
        for _ in range(args.rate):
            event = normal_payment()
            producer.produce(args.topic, key=event["card_id"], value=json.dumps(event))
            sent += 1
        producer.poll(0)
        time.sleep(max(0, 1 - (time.monotonic() - tick)))
    producer.flush()
    elapsed = time.monotonic() - started
    print(f"sent={sent} elapsed={elapsed:.2f}s achieved={sent / elapsed:.1f} events/s")


if __name__ == "__main__":
    main()
