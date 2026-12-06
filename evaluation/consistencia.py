"""
consistencia.py - Perdidas y duplicados (E6).

Compara lo que envio el productor (manifiesto JSONL de `producer.py --manifest`) con las
predicciones que llegaron al topic `predictions`. Cada evento se identifica por la pareja
(timestamp_ms, etiqueta real); como el esquema no lleva un identificador unico, la
comparacion es de multiconjuntos de esas claves. Sirve para detectar perdidas y
duplicados; no distingue dos eventos distintos con la misma clave, y para eso cuenta
las veces que aparece cada una.

Uso:
    python producer.py --csv ... --skip 50000 --limit 20000 --quiet --manifest reports/envio.jsonl
    python evaluation/consistencia.py --manifest reports/envio.jsonl --out reports/consistencia.json
Criterio de la memoria: 0 perdidas y 0 duplicados (el codigo de salida es 1 si no se cumple).
"""

import argparse
import sys
from collections import Counter

from common import compare_multisets, open_consumer, read_manifest, write_report


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--manifest", required=True)
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topic", default="predictions")
    ap.add_argument("--idle-timeout", type=float, default=15.0)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    start_ms, end_ms, sent = read_manifest(args.manifest)
    if start_ms is None:
        raise SystemExit("El manifiesto no tiene registro de inicio.")
    received = Counter()
    consumer = open_consumer(args.topic, args.bootstrap_servers, idle_timeout_s=args.idle_timeout)
    for msg in consumer:
        p = msg.value
        # solo predicciones de eventos ingeridos despues de empezar el envio (1 s de margen de reloj)
        if (p.get("ingest_ts_ms") or 0) >= start_ms - 1000:
            received[(p.get("timestamp_ms"), p.get("true_label"))] += 1

    res = compare_multisets(sent, received)
    print(f"Enviados: {res['sent']} | Predicciones: {res['received']} | "
          f"Perdidos: {res['lost']} | Duplicados: {res['duplicated']} | Inesperados: {res['unexpected']}")
    ok = res["lost"] == 0 and res["duplicated"] == 0
    print("Criterio 0 perdidas y 0 duplicados:", "CUMPLE" if ok else "NO CUMPLE")
    if args.out:
        write_report(args.out, res)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
