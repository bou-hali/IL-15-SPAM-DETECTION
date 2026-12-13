import csv
import email
import json
from datetime import datetime, timezone
from email.header import decode_header
from email.utils import parsedate_to_datetime
from pathlib import Path
from confluent_kafka import Producer
from pydantic import ValidationError

from config.ingestion_config import get_ingestion_config
from producers.models import SpamDetectionMessage


def delivery_report(err, msg):
    if err is not None:
        print(f"[Kafka Erreur] Échec de livraison : {err}")


def write_to_dlq(dlq_dir, source, raw_data, error_reason):
    path = Path(dlq_dir)
    path.mkdir(parents=True, exist_ok=True)
    dlq_file = path / "failed_messages.jsonl"
    record = {
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": source,
        "error": str(error_reason),
        "raw_data": raw_data,
    }
    with open(dlq_file, mode="a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def decode_mime_header(raw_header):
    if not raw_header:
        return None
    parts = []
    for text, charset in decode_header(raw_header):
        if isinstance(text, bytes):
            parts.append(text.decode(charset or "utf-8", errors="replace"))
        else:
            parts.append(text)
    return "".join(parts).strip() or None


def extract_email_body(parsed_msg):
    if parsed_msg.is_multipart():
        for part in parsed_msg.walk():
            if part.get_content_type() == "text/plain" and "attachment" not in str(part.get("Content-Disposition", "")):
                payload = part.get_payload(decode=True)
                if payload is not None:
                    charset = part.get_content_charset() or "utf-8"
                    return payload.decode(charset, errors="replace")
        return ""
    payload = parsed_msg.get_payload(decode=True)
    if payload is not None:
        charset = parsed_msg.get_content_charset() or "utf-8"
        return payload.decode(charset, errors="replace")
    return str(parsed_msg.get_payload() or "")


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

    payload = message_obj.model_dump_json().encode("utf-8")
    key = message_obj.message_id.encode("utf-8")
    while True:
        try:
            producer.produce(topic=topic, key=key, value=payload, callback=delivery_report)
            producer.poll(0)
            break
        except BufferError:
            producer.poll(1.0)


def open_text_with_encoding(file_path):
    for enc in ("utf-8", "latin-1"):
        try:
            with open(file_path, mode="r", encoding=enc, newline="") as f:
                f.read()
            return open(file_path, mode="r", encoding=enc, newline="")
        except UnicodeDecodeError:
            continue
    return open(file_path, mode="r", encoding="utf-8", errors="replace", newline="")


def ingest_sms(producer, config, limit=None):
    max_items = config.ingestion_limit if limit is None else limit
    sent = 0
    is_tsv = Path(config.sms_path).suffix.lower() not in {".csv"}

    with open_text_with_encoding(config.sms_path) as f:
        if is_tsv:
            rows = (
                {"v1": line.split("\t", 1)[0], "v2": line.split("\t", 1)[1]}
                for line in f
                if "\t" in line
            )
        else:
            rows = csv.DictReader(f)

        for row in rows:
            if max_items is not None and sent >= max_items:
                break
            raw_text = row.get("v2") or row.get("text") or ""
            raw_label = row.get("v1") or row.get("label") or ""
            try:
                msg = SpamDetectionMessage(
                    source="sms_spam_collection",
                    text=raw_text,
                    label=raw_label,
                )
                send_to_kafka(producer, config.kafka_topic_messages, msg)
                sent += 1
            except ValidationError as err:
                write_to_dlq(config.dlq_dir, "sms_spam_collection", dict(row), err)

    print(f"{sent} messages SMS envoyés vers Kafka.")
    return sent

def ingest_enron(producer, config, limit=50):


def ingest_enron(producer, config, limit=None):
    max_items = config.ingestion_limit if limit is None else limit
    csv.field_size_limit(10_000_000)
    sent = 0

    with open(config.enron_path, mode="r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if max_items is not None and sent >= max_items:
                break

            parsed = email.message_from_string(row.get("message", ""))
            body = extract_email_body(parsed)

            try:
                msg = SpamDetectionMessage(
                    source="enron_email_dataset",
                    sender=decode_mime_header(parsed.get("From")),
                    recipient=decode_mime_header(parsed.get("To")),
                    subject=decode_mime_header(parsed.get("Subject")),
                    text=body,
                    label=None,
                    event_time=parse_email_date(parsed.get("Date")),
                )
                send_to_kafka(producer, config.kafka_topic_messages, msg)
                sent += 1
            except ValidationError as err:
                write_to_dlq(config.dlq_dir, "enron_email_dataset", {"file": row.get("file")}, err)

    print(f"{sent} emails Enron envoyés vers Kafka.")
    return sent


if __name__ == "__main__":
    config = get_ingestion_config()
    print(f"Connexion à Kafka sur : {config.kafka_bootstrap_servers}")

    kafka_producer = Producer({
        "bootstrap.servers": config.kafka_bootstrap_servers,
        "acks": config.kafka_acks,
        "enable.idempotence": config.kafka_enable_idempotence,
        "retries": config.kafka_retries,
    })

    ingest_sms(kafka_producer, config)
    ingest_enron(kafka_producer, config)

    remaining = kafka_producer.flush(timeout=config.kafka_flush_timeout_seconds)
    if remaining > 0:
        print(f"Attention : {remaining} messages n'ont pas été confirmés avant le timeout.")
    else:
        print("Ingestion terminée avec succès !")