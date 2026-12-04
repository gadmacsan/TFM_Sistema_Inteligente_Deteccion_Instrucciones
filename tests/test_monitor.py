from prometheus_client import generate_latest

from metrics import HotPathMetrics, outcome


def test_outcome_matrix():
    assert outcome("DoS Hulk", "Bot") == "tp"
    assert outcome("DoS Hulk", "BENIGN") == "fn"
    assert outcome("BENIGN", "Bot") == "fp"
    assert outcome("BENIGN", "BENIGN") == "tn"


def test_observe_updates_counters_and_histograms():
    m = HotPathMetrics()
    m.observe({"predicted_label": "DoS Hulk", "true_label": "DoS Hulk", "ingest_ts_ms": 1000,
               "e2e_ms": 120.0, "infer_ms": 0.04}, record_ts_ms=1300, now=5.0)
    m.observe({"predicted_label": "BENIGN", "true_label": "BENIGN"}, record_ts_ms=1400, now=6.0)
    out = generate_latest(m.registry).decode()
    assert 'hotpath_predictions_total{predicted_label="DoS Hulk"} 1.0' in out
    assert "hotpath_alerts_total 1.0" in out
    assert 'hotpath_outcomes_total{outcome="tp"} 1.0' in out and 'hotpath_outcomes_total{outcome="tn"} 1.0' in out
    assert "hotpath_publish_latency_ms_count 1.0" in out and "hotpath_publish_latency_ms_sum 300.0" in out
    assert "hotpath_last_prediction_timestamp_seconds 6.0" in out
