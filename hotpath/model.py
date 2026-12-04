"""
model.py - Pipeline de scikit-learn, exportacion a ONNX y predictor ONNX.

El predictor ONNX replica lo que hace el UDF de Flink (carga el modelo y los metadatos,
comprueba el orden de las features y predice sobre float32), de modo que un resultado
medido aqui es el que se obtendria dentro de Flink.
"""

import json
import time
from pathlib import Path

import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline

from schema_v1 import FEATURE_FIELDS

RF_PARAMS = dict(n_estimators=100, max_depth=20, min_samples_leaf=2, class_weight="balanced_subsample")


def build_pipeline(seed=42, n_jobs=-1, **overrides):
    params = {**RF_PARAMS, **overrides}
    return Pipeline([
        ("imp", SimpleImputer(strategy="median")),
        ("rf", RandomForestClassifier(n_jobs=n_jobs, random_state=seed, **params)),
    ])


def export_onnx(model, onnx_path, opset=17):
    """Exporta el Pipeline a ONNX (entrada float32 [n, 26], salidas: etiqueta y probabilidades)."""
    from skl2onnx import convert_sklearn
    from skl2onnx.common.data_types import FloatTensorType
    onx = convert_sklearn(
        model, initial_types=[("input", FloatTensorType([None, len(FEATURE_FIELDS)]))],
        options={RandomForestClassifier: {"zipmap": False}},
        target_opset={"": opset, "ai.onnx.ml": 3},
    )
    Path(onnx_path).write_bytes(onx.SerializeToString())


class OnnxPredictor:
    """Carga un modelo .onnx y su .json de metadatos; predice sobre matrices [n, 26]."""

    def __init__(self, onnx_path, meta_path, threads=1):
        import onnxruntime as ort
        self.meta = json.loads(Path(meta_path).read_text(encoding="utf-8"))
        if self.meta["feature_order"] != FEATURE_FIELDS:
            raise RuntimeError("El orden de features del modelo no coincide con schema_v1.py")
        so = ort.SessionOptions()
        so.intra_op_num_threads = threads
        self.session = ort.InferenceSession(str(onnx_path), so, providers=["CPUExecutionProvider"])
        self.classes = self.meta.get("classes")

    def predict(self, X):
        x = np.asarray(X, dtype=np.float32)
        out = self.session.run(None, {"input": x})
        return np.asarray([str(v) for v in out[0]], dtype=object), np.max(out[1], axis=1)

    def latency_ms(self, X, n=500):
        """Latencia de inferencia de eventos sueltos (ms): mediana, p95 y p99."""
        x = np.asarray(X[:n], dtype=np.float32)
        self.session.run(None, {"input": x[:5]})
        lat = []
        for i in range(len(x)):
            t0 = time.perf_counter()
            self.session.run(None, {"input": x[i:i + 1]})
            lat.append((time.perf_counter() - t0) * 1000.0)
        lat = np.asarray(lat)
        return {"p50": float(np.percentile(lat, 50)), "p95": float(np.percentile(lat, 95)),
                "p99": float(np.percentile(lat, 99))}
