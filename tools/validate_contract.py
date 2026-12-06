"""
validate_contract.py - Valida mensajes de Kafka (o un JSONL) contra schema_v1.schema.json.

Es la prueba de contrato: actua como un consumidor independiente, que solo depende del
JSON Schema y no del codigo del Hot Path. Informa cuantos mensajes cumplen y los errores mas comunes.

Uso:
    python tools/validate_contract.py --topic network-events --max 5000
    python tools/validate_contract.py --jsonl reports/muestra.jsonl
Codigo de salida 1 si hay algun mensaje invalido.
"""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCHEMA_PATH = ROOT / "schema_v1.schema.json"


def load_validator(schema_path=SCHEMA_PATH):
    from jsonschema import Draft202012Validator
    return Draft202012Validator(json.loads(Path(schema_path).read_text(encoding="utf-8")))


def validate_messages(messages, validator):
    """Devuelve {'total','valid','invalid','errors': Counter por (campo, motivo)}."""
    total = valid = 0
    errors = Counter()
    for m in messages:
        total += 1
        errs = list(validator.iter_errors(m))
        if not errs:
            valid += 1
        for e in errs:
            field = ".".join(str(p) for p in e.absolute_path) or "(mensaje)"
            errors[(field, e.validator)] += 1
    return {"total": total, "valid": valid, "invalid": total - valid, "errors": errors}


def iter_kafka(topic, bootstrap, max_messages, idle_s):
    from kafka import KafkaConsumer
    c = KafkaConsumer(topic, bootstrap_servers=bootstrap, group_id=None, auto_offset_reset="earliest",
                      enable_auto_commit=False, consumer_timeout_ms=int(idle_s * 1000))
    for i, msg in enumerate(c):
        if i >= max_messages:
            break
        try:
            yield json.loads(msg.value.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            yield "<no es JSON>"


def iter_jsonl(path):
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--topic")
    src.add_argument("--jsonl")
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--max", type=int, default=5000)
    ap.add_argument("--idle-timeout", type=float, default=10.0)
    ap.add_argument("--schema", default=str(SCHEMA_PATH))
    args = ap.parse_args()

    validator = load_validator(args.schema)
    msgs = iter_kafka(args.topic, args.bootstrap_servers, args.max, args.idle_timeout) if args.topic else iter_jsonl(args.jsonl)
    res = validate_messages(msgs, validator)
    print(f"Mensajes: {res['total']} | validos: {res['valid']} | invalidos: {res['invalid']}")
    for (field, kind), n in res["errors"].most_common(10):
        print(f"  {n:>8}  {field}  ({kind})")
    sys.exit(0 if res["invalid"] == 0 and res["total"] > 0 else 1)


if __name__ == "__main__":
    main()
