"""
producer.py - Reproduce un CSV de CICIDS2017 como trafico "en tiempo real" hacia Kafka.

Requiere el CSV de GeneratedLabelledFlows.zip (trae Timestamp y Protocol). Si faltan,
genera un timestamp sintetico y asume protocolo TCP (6).

Uso:
    pip install -r requirements.txt
    python producer.py --csv data/Wednesday-workingHours.pcap_ISCX.csv --scan          # 1) localizar los ataques
    python producer.py --csv data/Wednesday-workingHours.pcap_ISCX.csv --skip N --limit 2000   # 2) reproducir desde N
    python producer.py --csv ... --skip N --limit 20000 --rate 500 --manifest reports/envio.jsonl  # pruebas de carga
    python producer.py --csv data/Friday-16-02-2018_TrafficForML_CICFlowMeter.csv --dataset 2018   # CSE-CIC-IDS2018

Notas de diseno:
  - El nombre de columna se compara SIN espacios laterales (ver schema_v1.py).
  - NaN / Infinity se envian como null, nunca como string.
  - timestamp_ms es epoch UTC. El Kafka record timestamp (hora de envio) se usa
    aparte para medir latencia extremo a extremo; no hace falta un campo extra.
  - Las filas elegidas por --skip/--limit se ordenan por timestamp_ms antes de
    reproducirlas, porque el CSV no esta estrictamente en orden cronologico.
"""

import argparse
import csv
import json
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from hotpath.mapping_2018 import field_for_column, map_label_2018
from schema_v1 import (
    DEFAULT_TOPIC,
    FEATURE_FIELDS,
    SCHEMA_VERSION,
    WORKDAY_START_HOUR,
    clean_column_name,
    coerce,
    normalize_label,
    parse_timestamp_to_ms,
)


def resolve_columns(header):
    """Cabecera ya limpiada -> {campo de schema_v1 (o 'label'/'timestamp'): posicion}. Acepta nombres de 2017 y 2018."""
    index = {}
    for i, col in enumerate(header):
        f = field_for_column(col)
        if f and f not in index:
            index[f] = i
    return index


def load_events(csv_path, source_dataset, limit, skip, row_interval_ms, workday_start_hour, year=2017):
    events = []
    with open(csv_path, newline="", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        header = [clean_column_name(c) for c in next(reader)]
        index = resolve_columns(header)

        ts_idx = index.get("timestamp")
        has_real_ts = ts_idx is not None

        # columnas del esquema que no aparecen en este CSV (el protocolo se trata aparte)
        missing = [fld for fld in FEATURE_FIELDS if fld not in index and fld != "protocol"]
        if missing:
            print(f"AVISO: campos del esquema que no estan en el CSV (iran como null): {missing}\n")
        if not has_real_ts:
            print("AVISO: el CSV no trae Timestamp. Se genera uno sintetico respetando el orden de filas.")
            print("       Usa GeneratedLabelledFlows.zip para tener el tiempo real.\n")
        if "protocol" not in index:
            print("AVISO: el CSV no trae Protocol. Se asume 6 (TCP).\n")

        synthetic_base_ms = int(time.time() * 1000)
        # 2018 trae horas de 24 h: la correccion de +12 h es solo de los CSV de 2017
        hour_fix = workday_start_hour if year == 2017 else None

        for i, row in enumerate(reader):
            if i < skip:
                continue
            if limit and (i - skip) >= limit:
                break
            if len(row) < len(header):  # fila truncada
                continue

            event = {"schema_version": SCHEMA_VERSION, "source_dataset": source_dataset}

            if has_real_ts:
                event["timestamp_ms"] = parse_timestamp_to_ms(row[ts_idx], hour_fix)
            else:
                event["timestamp_ms"] = synthetic_base_ms + i * row_interval_ms

            for fld in FEATURE_FIELDS:
                if fld in index:
                    event[fld] = coerce(fld, row[index[fld]])
                elif fld == "protocol":
                    event[fld] = 6
                else:
                    event[fld] = None

            if "label" in index:
                raw_label = row[index["label"]]
                event["label"] = map_label_2018(raw_label) if year == 2018 else normalize_label(raw_label)
            else:
                event["label"] = None
            events.append(event)

    if has_real_ts:
        events.sort(key=lambda e: e["timestamp_ms"])  # sort estable
    return events, has_real_ts


def scan_labels(csv_path, chunk):
    """Recorre el CSV (sin Kafka) y muestra DONDE estan los ataques en el orden del fichero.
    --skip cuenta filas en ese orden, asi que esta tabla dice que valor usar."""
    from collections import Counter, OrderedDict
    with open(csv_path, newline="", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        header = [clean_column_name(c) for c in next(reader)]
        index = resolve_columns(header)
        if "label" not in index:
            raise SystemExit("El CSV no tiene columna Label")
        li = index["label"]
        total, chunks, first, last, cur = 0, [], OrderedDict(), {}, Counter()
        for i, row in enumerate(reader):
            if len(row) <= li:
                continue
            lab = normalize_label(row[li])
            cur[lab] += 1
            first.setdefault(lab, i); last[lab] = i
            total = i + 1
            if total % chunk == 0:
                chunks.append((total - chunk, total - 1, cur)); cur = Counter()
        if cur:
            chunks.append((total - sum(cur.values()), total - 1, cur))
    print(f"Filas totales: {total}\n")
    print(f"{'filas (orden del fichero)':<28}{'benignos':>10}{'ataques':>10}  tipos de ataque")
    for a, b, c in chunks:
        att = {k: v for k, v in c.items() if k != "BENIGN"}
        det = ", ".join(f"{k} {v}" for k, v in sorted(att.items(), key=lambda kv: -kv[1]))
        print(f"{a:>10} - {b:<15}{c.get('BENIGN', 0):>10}{sum(att.values()):>10}  {det}")
    print("\nPrimera / ultima fila de cada etiqueta:")
    for lab, i in first.items():
        print(f"  {lab:<20} {i:>9} -> {last[lab]:>9}")
    dense = [(a, c) for a, b, c in chunks if sum(v for k, v in c.items() if k != "BENIGN") >= 0.2 * sum(c.values())]
    if dense:
        a, c = dense[0]
        print(f"\nSugerencia: --skip {a}  (primer tramo con >= 20 % de ataques; mezcla benigno y ataque)")
    else:
        print("\nNo hay ningun tramo con >= 20 % de ataques; usa --scan-chunk menor o revisa el CSV.")


def fmt_time(ts_ms):
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%H:%M:%S")


def replay(events, topic, bootstrap_servers, speed, max_gap_s, has_real_ts, row_interval_ms,
           rate=None, manifest=None, quiet=False):
    """
    Publica los eventos en Kafka. Tres modos de ritmo:
      - real acelerado (por defecto, con Timestamp): espera = diferencia de timestamps / speed
      - sintetico (sin Timestamp): intervalo fijo row_interval_ms
      - tasa fija (--rate N): N eventos por segundo, ignorando los timestamps (pruebas de carga)
    Con `manifest` se guarda un JSONL con lo enviado (para medir perdidas y duplicados).
    """
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    if rate:
        modo = f"tasa fija de {rate:g} eventos/s"
    else:
        modo = f"real, acelerado x{speed:g}" if has_real_ts else f"sintetico ({row_interval_ms} ms/evento)"
    print(f"Reproduciendo {len(events)} eventos en modo {modo}...\n")

    mf = open(manifest, "w", encoding="utf-8") if manifest else None
    start_ms = int(time.time() * 1000)
    if mf:
        mf.write(json.dumps({"type": "start", "sent_ms": start_ms, "topic": topic, "n": len(events)}) + "\n")

    prev_ts = None
    benignos = ataques = 0
    t_start = time.perf_counter()

    for i, event in enumerate(events):
        if rate:
            # planificacion absoluta: no acumula deriva aunque un envio tarde mas de la cuenta
            wait = t_start + i / rate - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
        else:
            if has_real_ts:
                if prev_ts is None:
                    sleep_s = 0.0
                else:
                    delta_s = (event["timestamp_ms"] - prev_ts) / 1000
                    sleep_s = min(max(0.0, delta_s / speed), max_gap_s)
            else:
                sleep_s = row_interval_ms / 1000
            time.sleep(sleep_s)
            prev_ts = event["timestamp_ms"]

        producer.send(topic, event)
        if mf:
            mf.write(json.dumps({"ts": event["timestamp_ms"], "label": event.get("label"),
                                 "sent_ms": int(time.time() * 1000)}) + "\n")

        label = event.get("label") or "?"
        if label == "BENIGN":
            benignos += 1
            flag = "verde  (benigno)"
        else:
            ataques += 1
            flag = "ROJO   (ATAQUE)"
        if not quiet:
            print(f"[{fmt_time(event['timestamp_ms'])}] {flag} | {label:<20} | puerto {event.get('dst_port')}")

    producer.flush()
    elapsed = time.perf_counter() - t_start
    if mf:
        mf.write(json.dumps({"type": "end", "sent_ms": int(time.time() * 1000)}) + "\n")
        mf.close()
    print(f"\nReproduccion terminada. Total: {len(events)} | Benignos: {benignos} | Ataques: {ataques}"
          f" | {len(events) / max(elapsed, 1e-9):.0f} eventos/s")
    return {"n": len(events), "elapsed_s": elapsed, "achieved_rate": len(events) / max(elapsed, 1e-9),
            "benign": benignos, "attacks": ataques, "start_ms": start_ms, "end_ms": int(time.time() * 1000)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", required=True, help="Ruta al CSV, p. ej. data/Wednesday-workingHours.pcap_ISCX.csv")
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--speed", type=float, default=50.0, help="Multiplicador de velocidad (solo con Timestamp real)")
    parser.add_argument("--limit", type=int, default=2000, help="Numero maximo de filas a reproducir")
    parser.add_argument("--skip", type=int, default=0, help="Filas a saltar antes de empezar (para llegar a la zona de ataques)")
    parser.add_argument("--max-gap-s", type=float, default=3.0, help="Tope de espera entre eventos con timestamp real")
    parser.add_argument("--row-interval-ms", type=int, default=80, help="Espera fija entre eventos en modo sintetico")
    parser.add_argument("--no-hour-fix", action="store_true",
                        help=f"Desactiva la correccion +12h de horas sin AM/PM anteriores a las {WORKDAY_START_HOUR}:00")
    parser.add_argument("--dataset", choices=["2017", "2018"], default="2017",
                        help="Origen del CSV: CICIDS2017 (por defecto) o CSE-CIC-IDS2018 (columnas y etiquetas se traducen)")
    parser.add_argument("--rate", type=float, default=None,
                        help="Eventos por segundo fijos (ignora los timestamps); para pruebas de carga")
    parser.add_argument("--manifest", default=None,
                        help="Ruta de un JSONL donde guardar lo enviado (lo usa evaluation/consistencia.py)")
    parser.add_argument("--quiet", action="store_true", help="No imprimir una linea por evento")
    parser.add_argument("--scan", action="store_true",
                        help="No reproduce nada: muestra en que filas del CSV hay ataques y sugiere un --skip")
    parser.add_argument("--scan-chunk", type=int, default=25000, help="Tamano del tramo de la tabla de --scan")
    args = parser.parse_args()

    if args.scan:
        scan_labels(args.csv, args.scan_chunk)
        raise SystemExit(0)

    workday_hour = None if args.no_hour_fix else WORKDAY_START_HOUR
    year = int(args.dataset)
    events, has_real_ts = load_events(
        args.csv, "cicids2017" if year == 2017 else "cse-cic-ids2018", args.limit, args.skip,
        args.row_interval_ms, workday_hour, year=year
    )
    replay(events, args.topic, args.bootstrap_servers, args.speed, args.max_gap_s, has_real_ts,
           args.row_interval_ms, rate=args.rate, manifest=args.manifest, quiet=args.quiet)
