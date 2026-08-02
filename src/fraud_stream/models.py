from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Payment(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    event_id: UUID
    event_time: datetime
    account_id: str = Field(min_length=1, max_length=100)
    card_id: str = Field(min_length=1, max_length=100)
    amount: Decimal = Field(gt=0, max_digits=14, decimal_places=2)
    currency: str = Field(min_length=3, max_length=3)
    merchant_id: str = Field(min_length=1, max_length=100)
    country: str = Field(min_length=2, max_length=2)
    ip_address: str

    @field_validator("currency", "country")
    @classmethod
    def uppercase(cls, value: str) -> str:
        return value.upper()


class Alert(BaseModel):
    rule_name: str
    severity: str
    reason: str
