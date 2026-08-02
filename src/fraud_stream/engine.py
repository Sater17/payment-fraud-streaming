from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from fraud_stream.models import Alert, Payment


@dataclass(frozen=True)
class RuleConfig:
    high_amount: Decimal = Decimal("2000")
    velocity_count: int = 6
    velocity_window_seconds: int = 60
    small_amount: Decimal = Decimal("2")
    large_after_small: Decimal = Decimal("1000")
    pattern_window_seconds: int = 600
    shared_account_count: int = 3
    allowed_lateness_seconds: int = 120


class FraudEngine:
    """In-memory event-time rule engine suitable for a single Kafka partition owner."""

    def __init__(self, config: RuleConfig | None = None) -> None:
        self.config = config or RuleConfig()
        self.card_events: dict[str, deque[tuple[datetime, Decimal, str]]] = defaultdict(deque)
        self.seen_ids: dict[str, datetime] = {}
        self.max_event_time: datetime | None = None

    def evaluate(self, payment: Payment) -> list[Alert]:
        event_id = str(payment.event_id)
        event_time = self._utc(payment.event_time)
        if event_id in self.seen_ids:
            return []

        self.seen_ids[event_id] = event_time
        self.max_event_time = max(self.max_event_time or event_time, event_time)
        self._evict_old_state()

        history = self.card_events[payment.card_id]
        pattern_start = event_time - timedelta(seconds=self.config.pattern_window_seconds)
        relevant = [row for row in history if pattern_start <= row[0] <= event_time]
        alerts: list[Alert] = []

        if payment.amount >= self.config.high_amount:
            alerts.append(Alert(
                rule_name="high_amount",
                severity="high",
                reason=f"Amount {payment.amount} >= {self.config.high_amount}",
            ))

        velocity_start = event_time - timedelta(seconds=self.config.velocity_window_seconds)
        recent_count = sum(1 for timestamp, _, _ in history if velocity_start <= timestamp <= event_time)
        if recent_count + 1 >= self.config.velocity_count:
            alerts.append(Alert(
                rule_name="velocity",
                severity="high",
                reason=f"{recent_count + 1} card transactions within "
                       f"{self.config.velocity_window_seconds}s",
            ))

        has_small_probe = any(amount <= self.config.small_amount for _, amount, _ in relevant)
        if has_small_probe and payment.amount >= self.config.large_after_small:
            alerts.append(Alert(
                rule_name="small_then_large",
                severity="critical",
                reason="Large payment followed a small card-probing transaction",
            ))

        accounts = {account for _, _, account in relevant}
        accounts.add(payment.account_id)
        if len(accounts) >= self.config.shared_account_count:
            alerts.append(Alert(
                rule_name="card_shared_accounts",
                severity="critical",
                reason=f"Card used by {len(accounts)} accounts within "
                       f"{self.config.pattern_window_seconds}s",
            ))

        history.append((event_time, payment.amount, payment.account_id))
        return alerts

    def _evict_old_state(self) -> None:
        if self.max_event_time is None:
            return
        cutoff = self.max_event_time - timedelta(
            seconds=self.config.pattern_window_seconds + self.config.allowed_lateness_seconds
        )
        for card_id in list(self.card_events):
            history = self.card_events[card_id]
            while history and history[0][0] < cutoff:
                history.popleft()
            if not history:
                del self.card_events[card_id]
        self.seen_ids = {
            event_id: timestamp
            for event_id, timestamp in self.seen_ids.items()
            if timestamp >= cutoff
        }

    @staticmethod
    def _utc(value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
