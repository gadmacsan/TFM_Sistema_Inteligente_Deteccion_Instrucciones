"""
common.py - Utilidades compartidas por los scripts de evaluacion del sistema completo.

Las funciones puras (percentiles, resumenes, comparacion de multiconjuntos) no dependen de
Kafka y estan cubiertas por tests; solo `open_consumer` y `drain` hablan con el broker.
"""

import json
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def percentiles(values, qs=(50, 95, 99)):
    """Percentiles por interpolacion lineal (como numpy). Devuelve {} si no hay datos."""
    vals = sorted(v for v in values if v is not None)
    if not vals:
        return {}
    out = {}
    for q in qs:
        k = (len(vals) - 1) * q / 100.0
        lo, hi = int(k), min(int(k) + 1, len(vals) - 1)
        out[f"p{q}"] = vals[lo] + (vals[hi] - vals[lo]) * (k - lo)
    out["max"] = vals[-1]
    out["mean"] = sum(vals) / len(vals)
    out["n"] = len(vals)
    return out


def summarize_latencies(records):
    """
    `records`: lista de (kafka_record_ts_ms, prediccion) del topic predictions.
      pub_ms   : marca del registro en `predictions` menos la hora de ingesta (ingest_ts_ms):
                 latencia hasta que la prediccion queda publicada en Kafka (la mas completa)
      e2e_ms   : hasta que Flink termina de clasificar (la calcula el propio UDF)
      infer_ms : solo el tiempo de la inferencia ONNX
    """
    pub, e2e, inf = [], [], []
    for rec_ts, p in records:
        if p.get("ingest_ts_ms") is not None and rec_ts is not None:
            pub.append(rec_ts - p["ingest_ts_ms"])
        if p.get("e2e_ms") is not None:
            e2e.append(p["e2e_ms"])
        if p.get("infer_ms") is not None:
            inf.append(p["infer_ms"])
    return {"pub_ms": percentiles(pub), "e2e_ms": percentiles(e2e), "infer_ms": percentiles(inf)}


def compare_multisets(sent, received):
    """
    sent / received: Counter de claves. Devuelve perdidos (enviados que no llegaron),
    duplicados (llegaron mas veces de las enviadas) e inesperados (claves que no se enviaron).
    """
    sent, received = Counter(sent), Counter(received)
    lost = sum(max(0, n - received.get(k, 0)) for k, n in sent.items())
    dup = sum(max(0, received[k] - sent[k]) for k in received if k in sent)
    unexpected = sum(n for k, n in received.items() if k not in sent)
    return {"sent": sum(sent.values()), "received": sum(received.values()),
            "lost": lost, "duplicated": dup, "unexpected": unexpected}


def read_manifest(path):
    """Lee el JSONL de producer.py --manifest. Devuelve (start_ms, end_ms, Counter[(ts, label)])."""
    start_ms = end_ms = None
    keys = Counter()
    with open(path, encoding="utf-8") as f:
        for line in f:
            d = json.loads(line)
            if d.get("type") == "start":
                start_ms = d["sent_ms"]
            elif d.get("type") == "end":
                end_ms = d["sent_ms"]
            else:
                keys[(d["ts"], d["label"])] += 1
    return start_ms, end_ms, keys


def open_consumer(topic, bootstrap, from_beginning=True, idle_timeout_s=None):
    from kafka import KafkaConsumer
    return KafkaConsumer(
        topic, bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False,
        auto_offset_reset="earliest" if from_beginning else "latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=int(idle_timeout_s * 1000) if idle_timeout_s else float("inf"),
    )


def seek_to_end(consumer, wait_s=10):
    """Coloca el consumidor al final del topic ANTES de producir (para ver solo lo nuevo)."""
    deadline = time.time() + wait_s
    while not consumer.assignment() and time.time() < deadline:
        consumer.poll(timeout_ms=200)
    consumer.seek_to_end()
    consumer.poll(timeout_ms=0)


def write_report(path, data):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Informe guardado en {p}")
