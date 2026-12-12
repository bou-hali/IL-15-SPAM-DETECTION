import email
import json
import pytest
from pydantic import ValidationError

from config.ingestion_config import get_ingestion_config
from producers.models import SpamDetectionMessage
from producers.producer import (
    decode_mime_header,
    extract_email_body,
    ingest_sms,
)


class FakeKafkaProducer:
    """Faux producteur Kafka pour tester sans démarrer Docker."""
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value, callback=None):
        self.messages.append((topic, key, value))
        if callback:
            callback(None, value)

    def poll(self, timeout):
        pass


def test_valid_sms_message():
    msg = SpamDetectionMessage(
        source="sms_spam_collection",
        text="Free entry in 2 a wkly comp",
        label="spam",
    )
    assert msg.source == "sms_spam_collection"
    assert msg.label == "spam"
    assert len(msg.message_id) > 0


def test_valid_enron_message():
    msg = SpamDetectionMessage(
        source="enron_email_dataset",
        sender="phillip.allen@enron.com",
        subject="Meeting",
        text="Let's meet tomorrow.",
        label=None,
    )
    assert msg.label is None


def test_empty_text_fails():
    with pytest.raises(ValidationError):
        SpamDetectionMessage(source="sms_spam_collection", text="   ")


def test_enron_multipart_and_mime_decoding():
    raw_email = (
        "From: phillip.allen@enron.com\n"
        "Subject: =?utf-8?B?UsOpdW5pb24gdXJnZW50ZQ==?=\n"
        "Content-Type: multipart/alternative; boundary=\"sep\"\n\n"
        "--sep\n"
        "Content-Type: text/plain; charset=\"utf-8\"\n"
        "Content-Transfer-Encoding: base64\n\n"
        "Qm9uam91ciwgbGUgcmFwcG9ydCBlc3QgcHLDqnQu\n"
        "--sep--\n"
    )
    parsed = email.message_from_string(raw_email)
    assert decode_mime_header(parsed.get("Subject")) == "Réunion urgente"
    assert extract_email_body(parsed) == "Bonjour, le rapport est prêt."


def test_ingest_sms_tsv_and_dlq(tmp_path):
    tsv_file = tmp_path / "SMSSpamCollection"
    tsv_file.write_text(
        "ham\tBonjour ça va ?\n"
        "spam\tGagnez un prix !\n"
        "ham\t   \n",  # Ligne invalide (texte vide) -> doit aller dans la DLQ
        encoding="latin-1",
    )
    dlq_dir = tmp_path / "dlq"
    config = get_ingestion_config(dlq_dir_override=str(dlq_dir))
    # Remplacer sms_path temporairement via object.__setattr__ (dataclass frozen)
    object.__setattr__(config, "sms_path", str(tsv_file))
    object.__setattr__(config, "ingestion_limit", None)

    fake_producer = FakeKafkaProducer()
    sent = ingest_sms(fake_producer, config)

    assert sent == 2
    assert len(fake_producer.messages) == 2

    dlq_file = dlq_dir / "failed_messages.jsonl"
    assert dlq_file.exists()
    dlq_record = json.loads(dlq_file.read_text(encoding="utf-8").strip())
    assert dlq_record["source"] == "sms_spam_collection"