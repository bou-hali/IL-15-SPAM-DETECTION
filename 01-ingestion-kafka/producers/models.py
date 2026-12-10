import uuid
from datetime import datetime, timezone
from typing import Literal, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator


class SpamDetectionMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    message_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    source: Literal["sms_spam_collection", "enron_email_dataset"]
    sender: Optional[str] = None
    recipient: Optional[str] = None
    subject: Optional[str] = None
    text: str
    label: Optional[Literal["spam", "ham"]] = None
    event_time: Optional[str] = None
    ingestion_time: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    )

    @field_validator("text")
    @classmethod
    def check_text_not_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Le texte du message ne peut pas être vide")
        return cleaned

    @field_validator("label", mode="before")
    @classmethod
    def clean_label(cls, value):
        if isinstance(value, str):
            cleaned = value.strip().lower()
            return cleaned if cleaned else None
        return value