"""
generalizacion_2018.py - Prueba de generalizacion externa (E7).

Evalua el modelo entrenado con CICIDS2017 (miercoles) sobre un dia de CSE-CIC-IDS2018
(por defecto, el 16-02-2018 con DoS SlowHTTPTest y Hulk) SIN reentrenar. Es la medida
honesta del rendimiento: el 2017 de prueba comparte episodios de ataque con el de
entrenamiento, el 2018 es una captura distinta, en otra red y otros equipos.

Uso:
    python evaluation/generalizacion_2018.py \\
        --csv data/2018/Friday-16-02-2018_TrafficForML_CICFlowMeter.csv \\
        --model models/hotpath_rf_v1 --out reports/generalizacion_2018.json
Las etiquetas de 2018 se traducen con hotpath/mapping_2018.py; las que no tienen
equivalente en 2017 (p. ej. SlowHTTPTest) cuentan como ataque en la vista binaria.
"""

import argparse
import json
from pathlib import Path

from common import write_report  # noqa: F401  (ajusta sys.path al importar)
from hotpath.dataset import clean, load_flows
from hotpath.metrics import evaluate
from hotpath.model import OnnxPredictor
from schema_v1 import FEATURE_FIELDS


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", required=True)
    ap.add_argument("--model", default="models/hotpath_rf_v1", help="Ruta sin extension (.onnx y .json)")
    ap.add_argument("--max-rows", type=int, default=None)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    df, rep = load_flows(args.csv, year=2018, max_rows=args.max_rows)
    if rep["missing_features"]:
        print("AVISO: features sin columna equivalente en 2018 (se imputan):", rep["missing_features"])
    df, info = clean(df, drop_duplicates=True, rare_threshold=0)
    print(f"Filas: {info['rows_in']} -> {info['rows_out']} tras limpieza | etiquetas: {df['label'].value_counts().to_dict()}")

    pred = OnnxPredictor(Path(args.model).with_suffix(".onnx"), Path(args.model).with_suffix(".json"))
    X = df[FEATURE_FIELDS].to_numpy()   # los NaN los imputa la tuberia (va dentro del ONNX)
    y_pred, _ = pred.predict(X)
    res = evaluate(df["label"].to_numpy(), y_pred)

    b = res["binary"]
    print(f"\nBinaria: recall {b['recall']:.4f} | precision {b['precision']:.4f} | F1 {b['f1']:.4f} | FPR {b['fpr']:.4%} "
          f"(TP {b['tp']}, FP {b['fp']}, FN {b['fn']}, TN {b['tn']})")
    print(f"F1 macro multiclase: {res['multiclass']['macro']['f1']:.4f}")
    for c, m in res["multiclass"]["per_class"].items():
        if m["support"]:
            print(f"  {c:<20} P {m['precision']:.3f}  R {m['recall']:.3f}  F1 {m['f1']:.3f}  n={m['support']}")
    if args.out:
        write_report(args.out, {"csv": Path(args.csv).name, "report_load": rep, "report_clean": info, **res})


if __name__ == "__main__":
    main()
