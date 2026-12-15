"""Tests unitaires : PAS besoin de Kafka (on utilise un faux producer)."""
import csv
import json
from dataclasses import replace

import pytest
from pydantic import ValidationError

from config.ingestion_config import get_ingestion_config, resolve_kafka_bootstrap_servers
from producers.models import SpamDetectionMessage
from producers.producer import ingest_enron, ingest_sms


class FakeProducer:
    """Imite confluent_kafka.Producer : garde les messages en mémoire."""

    def __init__(self):
        self.sent = []

    def produce(self, topic, key, value, callback=None):
        self.sent.append({"topic": topic, "key": key, "value": json.loads(value)})

    def poll(self, t):
        pass

    def flush(self, timeout=0):
        return 0


EMAIL = (
    "Message-ID: <1@x>\nDate: Mon, 14 May 2001 16:39:00 -0700 (PDT)\n"
    "From: phillip.allen@enron.com\nTo: tim.belden@enron.com\n"
    "Subject: Meeting\n\nHi Tim, see you tomorrow."
)
EMAIL_VIDE = "Date: Mon, 14 May 2001 16:39:00 -0700\nFrom: a@enron.com\nSubject: vide\n\n   "


@pytest.fixture
def cfg(tmp_path):
    sms = tmp_path / "spam.csv"
    sms.write_text(
        'v1,v2,,,\nham,"Ok lar... Joking wif u oni...",,,\n'
        'spam,"WINNER!! Claim your prize",,,\n'
        'maybe,"label invalide",,,\n'
        'ham,"   ",,,\n',
        encoding="latin-1",
    )
    enron = tmp_path / "emails.csv"
    with open(enron, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["file", "message"])
        w.writerow(["allen-p/1.", EMAIL])
        w.writerow(["allen-p/2.", EMAIL_VIDE])
    return replace(
        get_ingestion_config(),
        sms_path=str(sms),
        enron_path=str(enron),
        dlq_dir=str(tmp_path / "dlq"),
        ingestion_limit=None,
    )


def test_sms_valides_envoyes_invalides_en_dlq(cfg):
    p = FakeProducer()
    assert ingest_sms(p, cfg) == 2
    assert [m["value"]["label"] for m in p.sent] == ["ham", "spam"]
    assert all(m["value"]["source"] == "sms_spam_collection" for m in p.sent)
    with open(f"{cfg.dlq_dir}/failed_messages.jsonl", encoding="utf-8") as f:
        dlq = f.read().strip().splitlines()
    assert len(dlq) == 2   


def test_enron_champs_extraits(cfg):
    p = FakeProducer()
    assert ingest_enron(p, cfg) == 1
    v = p.sent[0]["value"]
    assert v["sender"] == "phillip.allen@enron.com"
    assert v["recipient"] == "tim.belden@enron.com"
    assert v["subject"] == "Meeting"
    assert v["event_time"] == "2001-05-14T23:39:00Z"
    assert v["label"] is None


def test_limite(cfg):
    p = FakeProducer()
    assert ingest_sms(p, cfg, limit=1) == 1


def test_message_contrat():
    m = SpamDetectionMessage(source="sms_spam_collection", text="  hello ", label=" SPAM ")
    assert m.text == "hello" and m.label == "spam" and m.ingestion_time.endswith("Z")
    with pytest.raises(ValidationError):
        SpamDetectionMessage(source="autre", text="x")
    with pytest.raises(ValidationError):
        SpamDetectionMessage(source="sms_spam_collection", text="x", champ_inconnu=1)


def test_adresse_kafka_docker_vs_local(monkeypatch):
    monkeypatch.setenv("KAFKA_INTERNAL_BROKER", "kafka:9092")
    monkeypatch.setenv("KAFKA_BROKER", "localhost:9094")
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    assert resolve_kafka_bootstrap_servers(in_docker=True) == "kafka:9092"
    assert resolve_kafka_bootstrap_servers(in_docker=False) == "localhost:9094"
