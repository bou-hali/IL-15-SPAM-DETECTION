"""Vérification manuelle : lit le VRAI topic `messages` et affiche un résumé.
Usage : python check_topic.py            (défaut localhost:9092, 10 s)
        python check_topic.py kafka:9092 (depuis Docker)
"""
import json
import sys
import time
import uuid
from collections import Counter

from confluent_kafka import Consumer

broker = sys.argv[1] if len(sys.argv) > 1 else "localhost:9092"
c = Consumer({"bootstrap.servers": broker, "group.id": f"check-{uuid.uuid4().hex[:6]}", "auto.offset.reset": "earliest"})
c.subscribe(["messages"])

total, sources, labels, partitions, exemple = 0, Counter(), Counter(), Counter(), None
fin = time.time() + 10
while time.time() < fin:
    m = c.poll(1.0)
    if m is None or m.error():
        continue
    d = json.loads(m.value())
    total += 1
    sources[d["source"]] += 1
    labels[d["label"]] += 1
    partitions[m.partition()] += 1
    exemple = exemple or d
c.close()

print(f"Messages lus      : {total}")
print(f"Par source        : {dict(sources)}")
print(f"Par label         : {dict(labels)}   (None = Enron, normal)")
print(f"Par partition     : {dict(partitions)}")
print(f"Exemple           : {json.dumps(exemple, ensure_ascii=False)[:300]}")
