"""
Data models for the AI Communication Classifier pipeline.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional


class ClassificationStatus(str, Enum):
    PENDING = "PENDING"
    CLASSIFIED = "CLASSIFIED"
    FAILED = "FAILED"


# Canonical 2-word reason codes accepted by the classifier
VALID_REASON_CODES = {
    "Payment Dispute",
    "Shipping Delay",
    "Account Issue",
    "Policy Query",
    "Refund Request",
    "Inventory Low",
    "Listing Error",
    "Account Suspended",
    "Fee Dispute",
    "Performance Issue",
    "Other Issue",
}


@dataclass
class SellerCommunication:
    seller_id: str
    message: str
    communication_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    channel: str = "email"                        # email | chat | ticket
    created_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def to_dict(self) -> dict:
        return {
            "communication_id": self.communication_id,
            "seller_id": self.seller_id,
            "message": self.message,
            "channel": self.channel,
            "created_at": self.created_at,
        }


@dataclass
class ClassificationResult:
    communication_id: str
    seller_id: str
    message: str
    reason_code: str        # exactly 2 words
    reason_summary: str     # exactly 2 lines
    status: ClassificationStatus
    channel: str = "email"
    created_at: str = ""
    classified_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    error_message: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "communication_id": self.communication_id,
            "seller_id": self.seller_id,
            "message": self.message,
            "reason_code": self.reason_code,
            "reason_summary": self.reason_summary,
            "status": self.status.value,
            "channel": self.channel,
            "created_at": self.created_at,
            "classified_at": self.classified_at,
            "error_message": self.error_message,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "ClassificationResult":
        return cls(
            communication_id=data["communication_id"],
            seller_id=data["seller_id"],
            message=data.get("message", ""),
            reason_code=data.get("reason_code", ""),
            reason_summary=data.get("reason_summary", ""),
            status=ClassificationStatus(data.get("status", "PENDING")),
            channel=data.get("channel", "email"),
            created_at=data.get("created_at", ""),
            classified_at=data.get("classified_at", ""),
            error_message=data.get("error_message"),
        )


@dataclass
class SQSMessage:
    communication_id: str
    seller_id: str
    s3_bucket: str
    s3_key: str
    channel: str
    created_at: str

    def to_dict(self) -> dict:
        return {
            "communication_id": self.communication_id,
            "seller_id": self.seller_id,
            "s3_bucket": self.s3_bucket,
            "s3_key": self.s3_key,
            "channel": self.channel,
            "created_at": self.created_at,
        }
