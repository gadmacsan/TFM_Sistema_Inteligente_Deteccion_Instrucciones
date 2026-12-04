import json
import sys

import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "tools"))
import make_dashboard  # noqa: E402
import make_json_schema  # noqa: E402
import validate_contract  # noqa: E402
import producer  # noqa: E402


def test_committed_json_schema_matches_python_schema():
    committed = json.loads((ROOT / "schema_v1.schema.json").read_text(encoding="utf-8"))
    assert committed == make_json_schema.build_schema(), "Regenera con: python tools/make_json_schema.py"


def test_dashboard_json_is_current_and_uses_existing_metrics():
    committed = json.loads(make_dashboard.OUT.read_text(encoding="utf-8"))
    assert committed == make_dashboard.build(), "Regenera con: python tools/make_dashboard.py"
    exprs = " ".join(t["expr"] for p in committed["panels"] for t in p["targets"])
    for metric in ("hotpath_predictions_total", "hotpath_alerts_total", "hotpath_publish_latency_ms",
                   "hotpath_inference_ms", "hotpath_outcomes_total", "hotpath_last_prediction_timestamp_seconds",
                   "hotpath_consumer_lag_messages"):
        assert metric in exprs


def test_producer_events_satisfy_the_contract(csv2017, csv2018):
    v = validate_contract.load_validator(ROOT / "schema_v1.schema.json")
    for path, name, year in ((csv2017, "cicids2017", 2017), (csv2018, "cse-cic-ids2018", 2018)):
        events, has_ts = producer.load_events(str(path), name, 200, 0, 80, producer.WORKDAY_START_HOUR, year=year)
        assert has_ts and len(events) == 200
        res = validate_contract.validate_messages(events, v)
        assert res["invalid"] == 0, res["errors"]


def test_validator_flags_bad_messages():
    v = validate_contract.load_validator(ROOT / "schema_v1.schema.json")
    bad = [{"schema_version": "v2"}, "<no es JSON>"]
    res = validate_contract.validate_messages(bad, v)
    assert res["invalid"] == 2 and res["errors"]


def test_load_events_sorted_and_nulls(csv2017):
    events, _ = producer.load_events(str(csv2017), "cicids2017", 0, 0, 80, producer.WORKDAY_START_HOUR)
    ts = [e["timestamp_ms"] for e in events]
    assert ts == sorted(ts)
    assert events[5]["flow_byts_s"] is None and events[6]["flow_pkts_s"] is None
