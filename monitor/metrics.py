"""
metrics.py - Metricas Prometheus del Hot Path y logica para actualizarlas.

Separada del exportador para poder probarla sin Kafka: `HotPathMetrics.observe` recibe una
prediccion (el JSON del topic `predictions`) y la marca de tiempo del registro de Kafka.
"""

import time

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

LATENCY_BUCKETS_MS = (5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000)
INFER_BUCKETS_MS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)


def outcome(true_label, predicted_label):
    """Vista binaria de un evento: tp, fp, fn o tn (ataque = etiqueta distinta de BENIGN)."""
    t = true_label is not None and true_label != "BENIGN"
    p = predicted_label is not None and predicted_label != "BENIGN"
    return ("tp" if p else "fn") if t else ("fp" if p else "tn")


class HotPathMetrics:
    def __init__(self, registry=None):
        self.registry = registry or CollectorRegistry()
        r = self.registry
        self.predictions = Counter("hotpath_predictions_total", "Predicciones publicadas, por etiqueta predicha",
                                   ["predicted_label"], registry=r)
        self.outcomes = Counter("hotpath_outcomes_total", "Resultado binario frente a la etiqueta real (tp/fp/fn/tn)",
                                ["outcome"], registry=r)
        self.alerts = Counter("hotpath_alerts_total", "Eventos clasificados como ataque", registry=r)
        self.publish_latency = Histogram("hotpath_publish_latency_ms",
                                         "Ingesta en Kafka hasta prediccion publicada (ms)",
                                         buckets=LATENCY_BUCKETS_MS, registry=r)
        self.e2e_latency = Histogram("hotpath_e2e_latency_ms", "Ingesta hasta clasificado en Flink (ms)",
                                     buckets=LATENCY_BUCKETS_MS, registry=r)
        self.infer_latency = Histogram("hotpath_inference_ms", "Tiempo de inferencia ONNX por evento (ms)",
                                       buckets=INFER_BUCKETS_MS, registry=r)
        self.last_prediction = Gauge("hotpath_last_prediction_timestamp_seconds",
                                     "Instante (epoch s) de la ultima prediccion recibida", registry=r)
        self.lag = Gauge("hotpath_consumer_lag_messages", "Mensajes de `predictions` aun sin leer por el exportador",
                         registry=r)

    def observe(self, prediction, record_ts_ms=None, now=None):
        label = prediction.get("predicted_label") or "UNKNOWN"
        self.predictions.labels(predicted_label=label).inc()
        self.outcomes.labels(outcome=outcome(prediction.get("true_label"), label)).inc()
        if label != "BENIGN":
            self.alerts.inc()
        ing = prediction.get("ingest_ts_ms")
        if ing is not None and record_ts_ms is not None:
            self.publish_latency.observe(max(0.0, record_ts_ms - ing))
        if prediction.get("e2e_ms") is not None:
            self.e2e_latency.observe(max(0.0, prediction["e2e_ms"]))
        if prediction.get("infer_ms") is not None:
            self.infer_latency.observe(max(0.0, prediction["infer_ms"]))
        self.last_prediction.set(now if now is not None else time.time())
