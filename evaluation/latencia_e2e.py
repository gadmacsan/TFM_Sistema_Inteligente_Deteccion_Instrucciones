"""
latencia_e2e.py - Latencia extremo a extremo del Hot Path (E4).

Lee el topic `predictions` y calcula percentiles de tres medidas por evento:
  pub_ms   : marca del registro en `predictions` - ingest_ts_ms (ingesta en Kafka -> prediccion publicada)
  e2e_ms   : ingesta -> clasificado en Flink (la calcula el UDF)
  infer_ms : solo la inferencia ONNX

Uso (con Flink Job 2 en marcha y el productor ya ejecutado):
    python evaluation/latencia_e2e.py --since-minutes 10 --out reports/latencia_e2e.json
Criterio de exito de la memoria: p95 de pub_ms < 1000 ms.
"""

import argparse
import time

from common import open_consumer, summarize_latencies, write_report

THRESHOLD_MS = 1000.0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topic", default="predictions")
    ap.add_argument("--since-minutes", type=float, default=None,
                    help="Solo eventos ingeridos en los ultimos N minutos (por defecto, todos)")
    ap.add_argument("--idle-timeout", type=float, default=10.0, help="Segundos sin mensajes para terminar")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    since_ms = int((time.time() - args.since_minutes * 60) * 1000) if args.since_minutes else None
    consumer = open_consumer(args.topic, args.bootstrap_servers, idle_timeout_s=args.idle_timeout)
    records = []
    for msg in consumer:
        p = msg.value
        if since_ms is not None and (p.get("ingest_ts_ms") or 0) < since_ms:
            continue
        records.append((msg.timestamp, p))
    if not records:
        raise SystemExit("No hay predicciones en el periodo indicado.")

    res = summarize_latencies(records)
    print(f"Predicciones analizadas: {len(records)}\n")
    print(f"{'medida':<10}{'p50':>10}{'p95':>10}{'p99':>10}{'max':>10}   (ms)")
    for name in ("pub_ms", "e2e_ms", "infer_ms"):
        r = res[name]
        if r:
            print(f"{name:<10}{r['p50']:>10.2f}{r['p95']:>10.2f}{r['p99']:>10.2f}{r['max']:>10.2f}")
    if res["pub_ms"]:
        ok = res["pub_ms"]["p95"] < THRESHOLD_MS
        print(f"\nCriterio p95 < {THRESHOLD_MS:.0f} ms (pub_ms): {'CUMPLE' if ok else 'NO CUMPLE'}")
    else:
        print("\nLas predicciones no traen ingest_ts_ms: ejecuta el Job 2 con --time-mode ingest (por defecto).")
    if args.out:
        write_report(args.out, {"n": len(records), "threshold_ms": THRESHOLD_MS, **res})


if __name__ == "__main__":
    main()
