import csv
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Literal, Optional
from confluent_kafka import Producer
from dotenv import load_dotenv
from pydantic import BaseModel, Field

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC_NAME = os.getenv("KAFKA_TOPIC_MESSAGES", "messages")
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SMS_PATH = os.path.join(BASE_DIR, "datasets", "spam.csv")
ENRON_PATH = os.path.join(BASE_DIR, "datasets", "emails.csv")

class SpamDetectionMessage(BaseModel):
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

def delivery_report(err, msg):
    if err:
        print(f"[ERREUR] {err}")
    else:
        print(f"[OK] {msg.topic()} [partition {msg.partition()}]")

def stream_sms(producer, limit=50):
    with open(SMS_PATH, mode="r", encoding="latin-1") as f:
        for i, row in enumerate(csv.DictReader(f)):
            if i >= limit:
                break
            msg = SpamDetectionMessage(
                source="sms_spam_collection",
                text=row["v2"],
                label=row["v1"].lower(),
            )
            producer.produce(
                TOPIC_NAME,
                key=msg.message_id.encode("utf-8"),
                value=msg.model_dump_json().encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)
            time.sleep(0.2)

def stream_enron(producer, limit=50):
    csv.field_size_limit(10**7)
    with open(ENRON_PATH, mode="r", encoding="utf-8", errors="ignore") as f:
        for i, row in enumerate(csv.DictReader(f)):
            if i >= limit:
                break
            raw = row.get("message", "")
            parts = raw.split("\n\n", 1)
            body = parts[1] if len(parts) > 1 else raw
            msg = SpamDetectionMessage(
                source="enron_email_dataset",
                subject="Enron Email",
                text=body[:2000],
                label=None,
            )
            producer.produce(
                TOPIC_NAME,
                key=msg.message_id.encode("utf-8"),
                value=msg.model_dump_json().encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)
            time.sleep(0.2)

if __name__ == "__main__":
    producer = Producer({"bootstrap.servers": KAFKA_BROKER})
    print("Envoi SMS...")
    stream_sms(producer, limit=50)
    print("Envoi Enron...")
    stream_enron(producer, limit=50)
    producer.flush()
    print("Terminé !")