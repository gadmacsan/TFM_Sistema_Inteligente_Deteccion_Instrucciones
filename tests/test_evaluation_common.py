import json
from collections import Counter

import pytest

from common import compare_multisets, percentiles, read_manifest, summarize_latencies
from capacidad import level_stats


def test_percentiles_interpolate():
    r = percentiles(list(range(1, 101)))
    assert r["p50"] == pytest.approx(50.5) and r["p95"] == pytest.approx(95.05) and r["max"] == 100
    assert percentiles([]) == {} and percentiles([None]) == {}


def test_summarize_latencies_uses_record_ts_minus_ingest():
    recs = [(1500, {"ingest_ts_ms": 1000, "e2e_ms": 400.0, "infer_ms": 0.05}),
            (2300, {"ingest_ts_ms": 2000, "e2e_ms": None, "infer_ms": 0.04})]
    s = summarize_latencies(recs)
    assert s["pub_ms"]["max"] == 500 and s["pub_ms"]["n"] == 2
    assert s["e2e_ms"]["n"] == 1 and s["infer_ms"]["n"] == 2


def test_compare_multisets_detects_loss_dup_unexpected():
    sent = Counter({(1, "A"): 1, (2, "B"): 2, (3, "A"): 1})
    got = Counter({(1, "A"): 2, (2, "B"): 1, (9, "Z"): 1})
    r = compare_multisets(sent, got)
    assert r == {"sent": 4, "received": 4, "lost": 2, "duplicated": 1, "unexpected": 1}
    assert compare_multisets(sent, sent)["lost"] == 0


def test_read_manifest(tmp_path):
    p = tmp_path / "m.jsonl"
    lines = [{"type": "start", "sent_ms": 10}, {"ts": 5, "label": "A"}, {"ts": 5, "label": "A"},
             {"ts": 6, "label": "B"}, {"type": "end", "sent_ms": 99}]
    p.write_text("\n".join(json.dumps(x) for x in lines))
    s, e, keys = read_manifest(p)
    assert (s, e) == (10, 99) and keys == Counter({(5, "A"): 2, (6, "B"): 1})


def test_level_stats_sustained_and_saturated():
    ok = [(1000 + i, {"ingest_ts_ms": 900 + i}) for i in range(100)]          # latencia 100 ms
    assert level_stats(ok, 0, 2000, 100)["sustained"] is True
    slow = [(1000 + i, {"ingest_ts_ms": i}) for i in range(100)]               # ~1 s de latencia
    assert level_stats(slow, 0, 2000, 100)["sustained"] is False
    late = [(5000 + i, {"ingest_ts_ms": 900}) for i in range(100)]             # termina tras el envio
    st = level_stats(late, 0, 2000, 100)
    assert st["backlog_at_send_end"] == 100 and st["sustained"] is False
