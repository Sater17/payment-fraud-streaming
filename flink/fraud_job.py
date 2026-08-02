"""Stateful event-time fraud detection job for Apache Flink."""
import json
import os
from datetime import datetime
from decimal import Decimal

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer, KafkaRecordSerializationSchema, KafkaSink, KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ListStateDescriptor, ValueStateDescriptor

ALERTS = OutputTag("fraud-alerts", Types.STRING())


def event_timestamp(raw: str) -> int:
    value = json.loads(raw)["event_time"].replace("Z", "+00:00")
    return int(datetime.fromisoformat(value).timestamp() * 1000)


class FraudProcess(KeyedProcessFunction):
    def open(self, _):
        self.history = self.get_runtime_context().get_list_state(
            ListStateDescriptor("card-history", Types.PICKLED_BYTE_ARRAY())
        )
        self.seen = self.get_runtime_context().get_state(
            ValueStateDescriptor("seen-event-ids", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, raw, ctx):
        event = json.loads(raw)
        event_id = event["event_id"]
        now = event_timestamp(raw)
        cutoff = now - 720_000
        seen = {key: ts for key, ts in (self.seen.value() or {}).items() if ts >= cutoff}
        if event_id in seen:
            return
        seen[event_id] = now
        self.seen.update(seen)
        history = [item for item in self.history.get() if item["ts"] >= cutoff]
        amount = Decimal(str(event["amount"]))
        alerts = []
        if amount >= Decimal(os.getenv("HIGH_AMOUNT", "2000")):
            alerts.append(("high_amount", "high", f"Amount {amount} exceeds threshold"))
        recent = [item for item in history if now - 60_000 <= item["ts"] <= now]
        if len(recent) + 1 >= int(os.getenv("VELOCITY_COUNT", "6")):
            alerts.append(("velocity", "high", f"{len(recent) + 1} transactions within 60s"))
        pattern = [item for item in history if now - 600_000 <= item["ts"] <= now]
        if any(Decimal(item["amount"]) <= 2 for item in pattern) and amount >= 1000:
            alerts.append(("small_then_large", "critical", "Large payment followed a card probe"))
        accounts = {item["account"] for item in pattern} | {event["account_id"]}
        if len(accounts) >= 3:
            alerts.append(("card_shared_accounts", "critical", f"Card used by {len(accounts)} accounts"))
        event["is_suspicious"] = bool(alerts)
        yield json.dumps(event)
        for rule, severity, reason in alerts:
            ctx.output(ALERTS, json.dumps({
                "event_id": event_id, "rule_name": rule,
                "severity": severity, "reason": reason,
            }))
        history.append({"ts": now, "amount": str(amount), "account": event["account_id"]})
        self.history.update(history)


def kafka_sink(topic: str) -> KafkaSink:
    serializer = KafkaRecordSerializationSchema.builder().set_topic(topic) \
        .set_value_serialization_schema(SimpleStringSchema()).build()
    return KafkaSink.builder().set_bootstrap_servers("redpanda:9092") \
        .set_record_serializer(serializer).build()


env = StreamExecutionEnvironment.get_execution_environment()
env.enable_checkpointing(10_000)
env.get_checkpoint_config().set_checkpoint_storage("file:///checkpoints")
source = KafkaSource.builder().set_bootstrap_servers("redpanda:9092").set_topics("payments") \
    .set_group_id("flink-fraud-v1").set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
    .set_value_only_deserializer(SimpleStringSchema()).build()
watermarks = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(120)) \
    .with_timestamp_assigner(lambda value, _: event_timestamp(value))
enriched = env.from_source(source, watermarks, "payments").key_by(
    lambda raw: json.loads(raw)["card_id"]
).process(FraudProcess(), output_type=Types.STRING())
enriched.sink_to(kafka_sink("payments-enriched"))
enriched.get_side_output(ALERTS).sink_to(kafka_sink("fraud-alerts"))
env.execute("stateful-payment-fraud")
