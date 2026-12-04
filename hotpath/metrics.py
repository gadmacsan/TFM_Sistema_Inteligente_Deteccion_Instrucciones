"""
metrics.py - Metricas multiclase y de la vista binaria (ataque frente a benigno).
La vista binaria es la que dispararia una alerta; la multiclase dice QUE ataque se detecta.
"""

import numpy as np
from sklearn.metrics import confusion_matrix, precision_recall_fscore_support


def multiclass_report(y_true, y_pred, labels=None):
    """Precision, exhaustividad, F1 y soporte por clase, y F1 macro de las clases con soporte."""
    y_true, y_pred = np.asarray(y_true), np.asarray(y_pred)
    labels = labels or sorted(set(y_true) | set(y_pred))
    p, r, f, s = precision_recall_fscore_support(y_true, y_pred, labels=labels, zero_division=0)
    per_class = {c: {"precision": float(pi), "recall": float(ri), "f1": float(fi), "support": int(si)}
                 for c, pi, ri, fi, si in zip(labels, p, r, f, s)}
    with_support = [c for c in labels if per_class[c]["support"] > 0]
    macro = {k: float(np.mean([per_class[c][k] for c in with_support])) if with_support else 0.0
             for k in ("precision", "recall", "f1")}
    return {"per_class": per_class, "macro": macro, "n": int(len(y_true))}


def binary_report(y_true, y_pred):
    """Ataque (cualquier etiqueta distinta de BENIGN) frente a benigno."""
    yb = np.asarray(y_true) != "BENIGN"
    pb = np.asarray(y_pred) != "BENIGN"
    tn, fp, fn, tp = confusion_matrix(yb, pb, labels=[False, True]).ravel()
    p, r, f, _ = precision_recall_fscore_support(yb, pb, average="binary", zero_division=0)
    return {"precision": float(p), "recall": float(r), "f1": float(f),
            "fpr": float(fp / max(1, fp + tn)), "tp": int(tp), "fp": int(fp), "fn": int(fn), "tn": int(tn)}


def evaluate(y_true, y_pred):
    return {"multiclass": multiclass_report(y_true, y_pred), "binary": binary_report(y_true, y_pred)}
