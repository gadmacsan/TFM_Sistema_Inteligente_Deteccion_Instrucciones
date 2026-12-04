"""
predictions_exporter.py - Lee el topic `predictions` y expone metricas Prometheus en /metrics.

Prometheus las recoge y Grafana las dibuja (ver monitor/grafana). Usa un consumidor sin
grupo que empieza en el final del topic: muestra lo que pasa AHORA, no reprocesa el historico.

Uso local:   python monitor/predictions_exporter.py --bootstrap-servers localhost:9092
En Docker:   docker compose --profile monitor up -d --build      (Grafana en http://localhost:3000)
"""

import argparse
import json
import logging
import time

from kafka import KafkaConsumer
from prometheus_client import start_http_server

from metrics import HotPathMetrics

log = logging.getLogger("exporter")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topic", default="predictions")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--from-beginning", action="store_true", help="Leer tambien el historico del topic")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    m = HotPathMetrics()
    start_http_server(args.port, registry=m.registry)
    log.info("Metricas en http://0.0.0.0:%d/metrics", args.port)

    while True:   # reconecta si el broker aun no esta listo
        try:
            consumer = KafkaConsumer(
                args.topic, bootstrap_servers=args.bootstrap_servers, group_id=None, enable_auto_commit=False,
                auto_offset_reset="earliest" if args.from_beginning else "latest",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
            break
        except Exception as e:   # noqa: BLE001
            log.warning("Kafka no disponible (%s); reintento en 5 s", e)
            time.sleep(5)

    n = 0
    for msg in consumer:
        m.observe(msg.value, record_ts_ms=msg.timestamp)
        n += 1
        if n % 200 == 0:
            try:
                parts = consumer.assignment()
                end = consumer.end_offsets(parts)
                m.lag.set(sum(max(0, end[p] - consumer.position(p)) for p in parts))
            except Exception:   # noqa: BLE001
                pass


if __name__ == "__main__":
    main()
