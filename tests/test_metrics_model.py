import json

import numpy as np
import pytest

from hotpath.dataset import clean, load_flows
from hotpath.metrics import binary_report, evaluate, multiclass_report
from hotpath.model import OnnxPredictor, build_pipeline, export_onnx
from hotpath.split import chronological_split
from schema_v1 import FEATURE_FIELDS


def test_binary_report_counts():
    y = ["BENIGN", "BENIGN", "DoS Hulk", "DoS Hulk", "Bot"]
    p = ["BENIGN", "Bot", "DoS Hulk", "BENIGN", "DoS Hulk"]   # tn, fp, tp, fn, tp (aunque la clase falle)
    b = binary_report(y, p)
    assert (b["tn"], b["fp"], b["tp"], b["fn"]) == (1, 1, 2, 1)
    assert b["recall"] == pytest.approx(2 / 3) and b["fpr"] == pytest.approx(0.5)


def test_macro_ignores_classes_without_support():
    r = multiclass_report(["A", "A", "B"], ["A", "A", "C"], labels=["A", "B", "C"])
    assert r["per_class"]["C"]["support"] == 0
    assert r["macro"]["f1"] == pytest.approx((1.0 + 0.0) / 2)   # A y B; C no cuenta


def test_pipeline_onnx_parity_and_predictor(csv2017, tmp_path):
    df, _ = load_flows(csv2017)
    df, _ = clean(df)
    df, _ = chronological_split(df, n_blocks=5, min_block_s=1, embargo_s=2, min_rows_to_split=100)
    tr, te = df[df.split == "train"], df[df.split == "test"]
    model = build_pipeline(n_jobs=1, n_estimators=20, max_depth=8).fit(tr[FEATURE_FIELDS].to_numpy(), tr["label"])
    onnx_path = tmp_path / "m.onnx"
    export_onnx(model, onnx_path)
    meta = {"feature_order": FEATURE_FIELDS, "classes": [str(c) for c in model.named_steps["rf"].classes_]}
    (tmp_path / "m.json").write_text(json.dumps(meta))
    pred = OnnxPredictor(onnx_path, tmp_path / "m.json")
    X = te[FEATURE_FIELDS].to_numpy()          # con NaN: el imputador va dentro del ONNX
    labels, conf = pred.predict(X)
    assert (labels == model.predict(X)).mean() > 0.999
    assert ((conf > 0) & (conf <= 1 + 1e-5)).all()   # float32 puede dar 1.0000001
    res = evaluate(te["label"].to_numpy(), labels)
    assert res["binary"]["recall"] > 0.9
    assert set(pred.latency_ms(X, n=20)) == {"p50", "p95", "p99"}


def test_predictor_rejects_wrong_feature_order(tmp_path):
    (tmp_path / "m.json").write_text(json.dumps({"feature_order": FEATURE_FIELDS[::-1]}))
    with pytest.raises(RuntimeError):
        OnnxPredictor(tmp_path / "m.onnx", tmp_path / "m.json")
