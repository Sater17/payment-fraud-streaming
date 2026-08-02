from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

from fraud_stream.engine import FraudEngine, RuleConfig
from fraud_stream.models import Payment

BASE_TIME = datetime(2026, 7, 29, tzinfo=timezone.utc)


def make_payment(
    amount: str,
    *,
    seconds: int = 0,
    account: str = "account-1",
    card: str = "card-1",
    event_id=None,
) -> Payment:
    return Payment(
        event_id=event_id or uuid4(),
        event_time=BASE_TIME + timedelta(seconds=seconds),
        account_id=account,
        card_id=card,
        amount=Decimal(amount),
        currency="usd",
        merchant_id="merchant-1",
        country="vn",
        ip_address="203.0.113.1",
    )


def rule_names(alerts) -> set[str]:
    return {alert.rule_name for alert in alerts}


def test_high_amount() -> None:
    engine = FraudEngine()
    assert "high_amount" in rule_names(engine.evaluate(make_payment("2000")))


def test_velocity_rule_uses_time_window() -> None:
    engine = FraudEngine(RuleConfig(velocity_count=3, velocity_window_seconds=60))
    engine.evaluate(make_payment("10", seconds=0))
    engine.evaluate(make_payment("10", seconds=30))
    alerts = engine.evaluate(make_payment("10", seconds=59))
    assert "velocity" in rule_names(alerts)


def test_small_then_large() -> None:
    engine = FraudEngine()
    engine.evaluate(make_payment("1", seconds=0))
    alerts = engine.evaluate(make_payment("1500", seconds=30))
    assert "small_then_large" in rule_names(alerts)


def test_shared_card_accounts() -> None:
    engine = FraudEngine()
    engine.evaluate(make_payment("10", account="a"))
    engine.evaluate(make_payment("10", seconds=1, account="b"))
    alerts = engine.evaluate(make_payment("10", seconds=2, account="c"))
    assert "card_shared_accounts" in rule_names(alerts)


def test_duplicate_event_is_ignored() -> None:
    engine = FraudEngine()
    duplicate_id = uuid4()
    payment = make_payment("2500", event_id=duplicate_id)
    assert engine.evaluate(payment)
    assert engine.evaluate(payment) == []


def test_old_small_payment_does_not_trigger_pattern() -> None:
    engine = FraudEngine()
    engine.evaluate(make_payment("1", seconds=0))
    alerts = engine.evaluate(make_payment("1500", seconds=601))
    assert "small_then_large" not in rule_names(alerts)
