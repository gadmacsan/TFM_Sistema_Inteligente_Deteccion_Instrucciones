"""
capacidad.py - Capacidad sostenida del Hot Path (E5).

Para cada tasa de entrada (eventos/s) publica N eventos a esa tasa fija y mide cuantos
procesa Flink y con que latencia. Una tasa es sostenible si Flink no acumula retraso:
al terminar el envio queda por procesar como maximo el 5 % y el p95 de la latencia de
publicacion se mantiene por debajo del umbral.

Uso:
    python evaluation/capacidad.py --csv data/Wednesday-workingHours.pcap_ISCX.csv --skip 50000 \\
        --rates 50,100,200,400,800 --events-per-level 5000 --out reports/capacidad.json
Requiere el Job 2 en marcha. El productor es un script de Python: si la tasa pedida no se
alcanza (columna 'enviado'), el limite es el productor y no Flink.
"""

import argparse
import time

from common import open_consumer, percentiles, seek_to_end, write_report

LAT_THRESHOLD_MS = 1000.0
BACKLOG_FRACTION = 0.05


def level_stats(records, t0_ms, t_end_ms, n_sent):
    """
    records: (kafka_record_ts_ms, prediccion) con ingest_ts_ms >= t0_ms.
    Procesadas 'a tiempo' = las publicadas antes de que terminara el envio.
    """
    done_by_end = sum(1 for ts, _ in records if ts is not None and ts <= t_end_ms)
    lat = [ts - p["ingest_ts_ms"] for ts, p in records if ts is not None and p.get("ingest_ts_ms") is not None]
    pct = percentiles(lat)
    backlog = n_sent - done_by_end
    sustained = bool(pct) and pct["p95"] < LAT_THRESHOLD_MS and backlog <= BACKLOG_FRACTION * n_sent
    return {"processed": len(records), "processed_by_send_end": done_by_end, "backlog_at_send_end": backlog,
            "lost_or_pending": n_sent - len(records), "latency_ms": pct, "sustained": sustained}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", required=True)
    ap.add_argument("--dataset", choices=["2017", "2018"], default="2017")
    ap.add_argument("--skip", type=int, default=0)
    ap.add_argument("--rates", default="50,100,200,400,800")
    ap.add_argument("--events-per-level", type=int, default=5000)
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topic", default="network-events")
    ap.add_argument("--out-topic", default="predictions")
    ap.add_argument("--drain-timeout", type=float, default=60.0, help="Segundos de espera tras cada nivel")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    import producer
    year = int(args.dataset)
    events, _ = producer.load_events(args.csv, "cicids2017" if year == 2017 else "cse-cic-ids2018",
                                     args.events_per_level, args.skip, 80,
                                     producer.WORKDAY_START_HOUR, year=year)
    if len(events) < args.events_per_level:
        print(f"AVISO: el CSV aporta {len(events)} eventos (< {args.events_per_level}); se usaran esos.")
    results = []
    print(f"{'tasa pedida':>12}{'enviado/s':>11}{'procesadas':>12}{'retraso fin':>13}{'p50 ms':>9}{'p95 ms':>9}{'p99 ms':>9}  sostenible")
    for rate in [float(r) for r in args.rates.split(",")]:
        consumer = open_consumer(args.out_topic, args.bootstrap_servers, from_beginning=False)
        seek_to_end(consumer)
        t0 = int(time.time() * 1000)
        sent = producer.replay(events, args.topic, args.bootstrap_servers, 1.0, 0.0, False, 0,
                               rate=rate, manifest=None, quiet=True)
        records, deadline = [], time.time() + args.drain_timeout
        while len(records) < sent["n"] and time.time() < deadline:
            for batch in consumer.poll(timeout_ms=500).values():
                for m in batch:
                    p = m.value
                    if (p.get("ingest_ts_ms") or 0) >= t0:
                        records.append((m.timestamp, p))
        consumer.close()
        st = level_stats(records, t0, sent["end_ms"], sent["n"])
        row = {"offered_rate": rate, "achieved_send_rate": sent["achieved_rate"], "n_sent": sent["n"], **st}
        results.append(row)
        lat = st["latency_ms"] or {}
        print(f"{rate:>12.0f}{sent['achieved_rate']:>11.0f}{st['processed']:>12}{st['backlog_at_send_end']:>13}"
              f"{lat.get('p50', float('nan')):>9.0f}{lat.get('p95', float('nan')):>9.0f}{lat.get('p99', float('nan')):>9.0f}"
              f"  {'si' if st['sustained'] else 'no'}")
    ok = [r["offered_rate"] for r in results if r["sustained"]]
    print(f"\nMayor tasa sostenible probada: {max(ok):.0f} eventos/s" if ok else "\nNinguna tasa probada es sostenible.")
    if args.out:
        write_report(args.out, {"events_per_level": args.events_per_level, "levels": results})


if __name__ == "__main__":
    main()
