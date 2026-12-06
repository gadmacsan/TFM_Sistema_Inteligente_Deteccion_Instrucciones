"""
make_dashboard.py - Genera monitor/grafana/dashboards/hotpath.json (dashboard de Grafana).

Se genera por codigo para que sea revisable y reproducible; el JSON resultante es el que
Grafana carga por provisioning. Todas las consultas leen las metricas de monitor/metrics.py.

Uso:  python tools/make_dashboard.py
"""

import json
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "monitor" / "grafana" / "dashboards" / "hotpath.json"
DS = {"type": "prometheus", "uid": "prom"}


def target(expr, legend="", ref="A"):
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref}


def panel(pid, title, kind, x, y, w, h, targets, unit=None, desc=None, extra=None):
    p = {"id": pid, "type": kind, "title": title, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": targets, "fieldConfig": {"defaults": {}, "overrides": []}, "options": {}}
    if unit:
        p["fieldConfig"]["defaults"]["unit"] = unit
    if desc:
        p["description"] = desc
    if extra:
        p.update(extra)
    return p


def quantiles(metric, pid, title, x, y, w, h, desc):
    ts = [target(f"histogram_quantile({q}, sum(rate({metric}_bucket[1m])) by (le))", f"p{int(q * 100)}", chr(65 + i))
          for i, q in enumerate((0.5, 0.95, 0.99))]
    return panel(pid, title, "timeseries", x, y, w, h, ts, unit="ms", desc=desc)


def build():
    panels = [
        panel(1, "Eventos clasificados (total)", "stat", 0, 0, 4, 4, [target("sum(hotpath_predictions_total)")]),
        panel(2, "Alertas de ataque (total)", "stat", 4, 0, 4, 4, [target("hotpath_alerts_total")],
              extra={"fieldConfig": {"defaults": {"color": {"mode": "fixed", "fixedColor": "red"}}, "overrides": []}}),
        panel(3, "Tasa de eventos", "stat", 8, 0, 4, 4, [target("sum(rate(hotpath_predictions_total[30s]))")], unit="ops"),
        panel(4, "Latencia p95 hasta publicacion", "stat", 12, 0, 4, 4,
              [target("histogram_quantile(0.95, sum(rate(hotpath_publish_latency_ms_bucket[1m])) by (le))")], unit="ms",
              desc="Criterio de exito: p95 < 1000 ms",
              extra={"fieldConfig": {"defaults": {"unit": "ms", "thresholds": {"mode": "absolute", "steps": [
                  {"color": "green", "value": None}, {"color": "red", "value": 1000}]}}, "overrides": []}}),
        panel(5, "Segundos desde la ultima prediccion", "stat", 16, 0, 4, 4,
              [target("time() - hotpath_last_prediction_timestamp_seconds")], unit="s",
              desc="Si crece, el Job 2 se ha parado o no llegan eventos"),
        panel(6, "Retraso del exportador", "stat", 20, 0, 4, 4, [target("hotpath_consumer_lag_messages")], unit="short"),
        panel(7, "Eventos por etiqueta predicha", "timeseries", 0, 4, 12, 8,
              [target("sum(rate(hotpath_predictions_total[30s])) by (predicted_label)", "{{predicted_label}}")], unit="ops",
              desc="Una ola de DoS Hulk, por ejemplo, aparece como un pico de esa etiqueta"),
        panel(8, "Benigno frente a ataque", "timeseries", 12, 4, 12, 8,
              [target('sum(rate(hotpath_predictions_total{predicted_label="BENIGN"}[30s]))', "benigno", "A"),
               target('sum(rate(hotpath_alerts_total[30s]))', "ataque", "B")], unit="ops"),
        quantiles("hotpath_publish_latency_ms", 9, "Latencia ingesta a publicacion", 0, 12, 12, 8,
                  "Marca del registro en predictions menos ingest_ts_ms"),
        quantiles("hotpath_inference_ms", 10, "Tiempo de inferencia ONNX", 12, 12, 12, 8,
                  "Solo el predict() del modelo dentro del UDF"),
        panel(11, "Aciertos y fallos (vista binaria)", "timeseries", 0, 20, 12, 8,
              [target("sum(rate(hotpath_outcomes_total[1m])) by (outcome)", "{{outcome}}")], unit="ops",
              desc="tp ataque detectado, fn ataque perdido, fp falsa alarma, tn benigno correcto"),
        panel(12, "Recall y precision en ventana de 5 min", "timeseries", 12, 20, 12, 8,
              [target('sum(increase(hotpath_outcomes_total{outcome="tp"}[5m])) / '
                      '(sum(increase(hotpath_outcomes_total{outcome="tp"}[5m])) + sum(increase(hotpath_outcomes_total{outcome="fn"}[5m])))',
                      "recall", "A"),
               target('sum(increase(hotpath_outcomes_total{outcome="tp"}[5m])) / '
                      '(sum(increase(hotpath_outcomes_total{outcome="tp"}[5m])) + sum(increase(hotpath_outcomes_total{outcome="fp"}[5m])))',
                      "precision", "B")], unit="percentunit",
              desc="Solo tiene sentido en la demo, donde conocemos la etiqueta real"),
    ]
    return {"uid": "hotpath-v1", "title": "Hot Path - Deteccion de intrusiones", "schemaVersion": 39, "version": 1,
            "refresh": "5s", "time": {"from": "now-15m", "to": "now"}, "timezone": "browser", "tags": ["tfm", "hotpath"],
            "panels": panels}


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(build(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Escrito {OUT} ({len(build()['panels'])} paneles)")
