import csv
import email
import json
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
from confluent_kafka import Producer
from pydantic import ValidationError

from config.ingestion_config import get_ingestion_config
from producers.models import SpamDetectionMessage


def parse_email_date(raw_date):
   
    if not raw_date:
        return None
    try:
        dt = parsedate_to_datetime(raw_date.strip())
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return None


def send_to_kafka(producer, topic, message_obj):
    
    payload = message_obj.model_dump_json().encode("utf-8")
    key = message_obj.message_id.encode("utf-8")
    producer.produce(topic=topic, key=key, value=payload)
    producer.poll(0)


def ingest_sms(producer, config, limit=50):
   
    sent = 0
    with open(config.sms_path, mode="r", encoding="latin-1", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if sent >= limit:
                break
            try:
                msg = SpamDetectionMessage(
                    source="sms_spam_collection",
                    text=row.get("v2", ""),
                    label=row.get("v1", ""),
                )
                send_to_kafka(producer, config.kafka_topic_messages, msg)
                sent += 1
                time.sleep(0.05)
            except ValidationError as err:
                print(f"[SMS Ignoré] Ligne invalide : {err}")
    print(f" {sent} messages SMS envoyés vers Kafka.")


def ingest_enron(producer, config, limit=50):
     
    csv.field_size_limit(10_000_000)
    sent = 0
    with open(config.enron_path, mode="r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if sent >= limit:
                break

            parsed = email.message_from_string(row.get("message", ""))
            body = parsed.get_payload()
            if isinstance(body, list):
                body = str(body[0].get_payload())

            try:
                msg = SpamDetectionMessage(
                    source="enron_email_dataset",
                    sender=parsed.get("From"),
                    recipient=parsed.get("To"),
                    subject=parsed.get("Subject"),
                    text=str(body),
                    label=None,
                    event_time=parse_email_date(parsed.get("Date")),
                )
                send_to_kafka(producer, config.kafka_topic_messages, msg)
                sent += 1
                time.sleep(0.05)
            except ValidationError as err:
                print(f"[Enron Ignoré] Email invalide : {err}")
    print(f"{sent} emails Enron envoyés vers Kafka.")


if __name__ == "__main__":
    config = get_ingestion_config()
    print(f"Connexion à Kafka sur : {config.kafka_bootstrap_servers}")

    kafka_producer = Producer({
        "bootstrap.servers": config.kafka_bootstrap_servers,
        "acks": config.kafka_acks,
        "enable.idempotence": config.kafka_enable_idempotence,
    })

    ingest_sms(kafka_producer, config, limit=50)
    ingest_enron(kafka_producer, config, limit=50)

    kafka_producer.flush()
    print(" Ingestion terminée avec succès !")