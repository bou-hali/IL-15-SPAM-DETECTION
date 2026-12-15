"""Test d'INTÉGRATION : nécessite Kafka démarré (docker compose up -d kafka).

Il vérifie le vrai trajet :  CSV -> producer -> Kafka -> consumer.
Il utilise un topic temporaire (messages_test_xxxx) : le vrai topic `messages` n'est pas touché.
Si Kafka n'est pas joignable, le test est SKIPPED (il ne casse pas la CI).

Lancer :  python -m pytest tests/test_integration_kafka.py -v
Adresse Kafka : variable TEST_KAFKA_BROKER (défaut localhost:9094 depuis Windows).
"""
import os
import time
import uuid
from dataclasses import replace

import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from config.ingestion_config import get_ingestion_config
from producers.models import SpamDetectionMessage
from producers.producer import ingest_sms

BROKER = os.getenv("TEST_KAFKA_BROKER", "localhost:9092")

@pytest.fixture(scope="module")
def admin():
    a = AdminClient({"bootstrap.servers": BROKER})
    try:
        a.list_topics(timeout=5)
    except Exception as e:  
        pytest.skip(f"Kafka injoignable sur {BROKER} : {e}")
    return a


@pytest.fixture
def topic(admin):
    name = f"messages_test_{uuid.uuid4().hex[:8]}"
    for f in admin.create_topics([NewTopic(name, num_partitions=3, replication_factor=1)]).values():
        f.result()
    yield name
    admin.delete_topics([name])


def consume_all(topic, expected, timeout=20):
    c = Consumer(
        {
            "bootstrap.servers": BROKER,
            "group.id": f"test-{uuid.uuid4().hex[:6]}",
            "auto.offset.reset": "earliest",
        }
    )
    c.subscribe([topic])
    out, deadline = [], time.time() + timeout
    while len(out) < expected and time.time() < deadline:
        m = c.poll(1.0)
        if m is not None and m.error() is None:
            out.append(m)
    c.close()
    return out


def test_sms_de_bout_en_bout(topic, tmp_path):
    sms = tmp_path / "spam.csv"
    sms.write_text(
        'v1,v2,,,\nham,"Ok lar...",,,\nspam,"WINNER!! prize",,,\nham,"See you at 5",,,\nbad,"label invalide",,,\n',
        encoding="latin-1",
    )
    cfg = replace(
        get_ingestion_config(bootstrap_servers_override=BROKER, topic_override=topic),
        sms_path=str(sms),
        dlq_dir=str(tmp_path / "dlq"),
        ingestion_limit=None,
    )

    producer = Producer({"bootstrap.servers": BROKER, "acks": "all", "enable.idempotence": True})
    sent = ingest_sms(producer, cfg)
    assert producer.flush(15) == 0, "des messages n'ont pas été confirmés par Kafka"
    assert sent == 3  # le label invalide est rejeté

    received = consume_all(topic, expected=3)
    assert len(received) == 3, f"attendu 3 messages dans Kafka, reçu {len(received)}"

    labels = []
    for m in received:
        msg = SpamDetectionMessage.model_validate_json(m.value())  # respecte le contrat ?
        labels.append(msg.label)
    assert sorted(labels) == ["ham", "ham", "spam"]

    # le message invalide est dans la DLQ, pas dans Kafka
    assert (tmp_path / "dlq" / "failed_messages.jsonl").exists()
