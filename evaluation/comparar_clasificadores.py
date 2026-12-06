"""
comparar_clasificadores.py - Justificacion empirica del Random Forest (E8).

Entrena sobre el mismo reparto cronologico varios clasificadores y compara F1 macro,
recall binario y latencia de inferencia de evento suelto. Todos pasan por la misma
tuberia (imputador de mediana) para que la comparacion sea limpia.

Uso:
    python evaluation/comparar_clasificadores.py --csv data/Wednesday-workingHours.pcap_ISCX.csv \\
        --out reports/comparacion_clasificadores.json
"""

import argparse
import time

import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.tree import DecisionTreeClassifier

from common import write_report
from hotpath.dataset import clean, load_flows
from hotpath.metrics import evaluate
from hotpath.model import RF_PARAMS
from hotpath.split import chronological_split
from schema_v1 import FEATURE_FIELDS, WORKDAY_START_HOUR


def candidates(seed=42):
    imp = lambda: ("imp", SimpleImputer(strategy="median"))  # noqa: E731
    return {
        "RandomForest (elegido)": Pipeline([imp(), ("m", RandomForestClassifier(n_jobs=-1, random_state=seed, **RF_PARAMS))]),
        "DecisionTree": Pipeline([imp(), ("m", DecisionTreeClassifier(max_depth=20, min_samples_leaf=2,
                                                                      class_weight="balanced", random_state=seed))]),
        "HistGradientBoosting": Pipeline([imp(), ("m", HistGradientBoostingClassifier(max_iter=100, class_weight="balanced",
                                                                                      random_state=seed))]),
        "LogisticRegression": Pipeline([imp(), ("sc", StandardScaler()),
                                        ("m", LogisticRegression(max_iter=300, class_weight="balanced"))]),
    }


def single_event_latency_ms(model, X, n=300):
    x = X[:n]
    model.predict(x[:5])
    lat = []
    for i in range(len(x)):
        t0 = time.perf_counter()
        model.predict(x[i:i + 1])
        lat.append((time.perf_counter() - t0) * 1000.0)
    return float(np.percentile(lat, 50)), float(np.percentile(lat, 95))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", required=True)
    ap.add_argument("--max-rows", type=int, default=None)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    df, _ = load_flows(args.csv, year=2017, workday_start_hour=WORKDAY_START_HOUR, max_rows=args.max_rows)
    df, _ = clean(df)
    df, _ = chronological_split(df)
    tr, te = df[df.split == "train"], df[df.split == "test"]
    Xtr, ytr = tr[FEATURE_FIELDS].to_numpy(), tr["label"].to_numpy()
    Xte, yte = te[FEATURE_FIELDS].to_numpy(), te["label"].to_numpy()
    print(f"train {len(tr)} | test {len(te)}\n")
    print(f"{'modelo':<26}{'F1 macro':>10}{'recall bin':>12}{'FPR':>9}{'fit s':>8}{'p50 ms':>9}{'p95 ms':>9}")
    rows = {}
    for name, model in candidates().items():
        t0 = time.perf_counter()
        model.fit(Xtr, ytr)
        fit_s = time.perf_counter() - t0
        res = evaluate(yte, model.predict(Xte))
        p50, p95 = single_event_latency_ms(model, Xte)
        rows[name] = {"f1_macro": res["multiclass"]["macro"]["f1"], "recall_binary": res["binary"]["recall"],
                      "fpr": res["binary"]["fpr"], "fit_s": fit_s, "latency_p50_ms": p50, "latency_p95_ms": p95}
        r = rows[name]
        print(f"{name:<26}{r['f1_macro']:>10.4f}{r['recall_binary']:>12.4f}{r['fpr']:>9.4%}{fit_s:>8.1f}{p50:>9.3f}{p95:>9.3f}")
    print("\nLa latencia es de scikit-learn; la del RF elegido en ONNX se mide en el cuaderno.")
    if args.out:
        write_report(args.out, rows)


if __name__ == "__main__":
    main()
