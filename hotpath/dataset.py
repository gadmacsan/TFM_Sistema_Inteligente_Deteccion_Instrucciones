"""
dataset.py - Carga de CSV de CICIDS2017 / CSE-CIC-IDS2018 a un DataFrame con los campos
de schema_v1 (26 features + label + timestamp_ms) y limpieza previa al entrenamiento.
"""

import numpy as np
import pandas as pd

from schema_v1 import (
    FEATURE_FIELDS,
    clean_column_name,
    normalize_label,
    parse_timestamp_to_ms,
)

from .mapping_2018 import field_for_column, map_label_2018


def load_flows(csv_path, year=2017, workday_start_hour=None, max_rows=None):
    """
    Lee un CSV y devuelve (df, informe). `df` trae FEATURE_FIELDS + label + timestamp_ms.
    Para 2017 puede aplicarse la correccion de +12 h de las horas de tarde sin AM/PM
    (`workday_start_hour`, p. ej. schema_v1.WORKDAY_START_HOUR); 2018 trae hora de 24 h.
    El informe lista las columnas que faltan y las etiquetas sin equivalente.
    """
    raw = pd.read_csv(csv_path, encoding_errors="replace", low_memory=False, nrows=max_rows)
    raw.columns = [clean_column_name(c) for c in raw.columns]

    found = {}
    for col in raw.columns:
        f = field_for_column(col)
        if f and f not in found:
            found[f] = col
    missing = [f for f in FEATURE_FIELDS + ["label", "timestamp"] if f not in found]
    if "label" in missing or "timestamp" in missing:
        raise ValueError(f"Al CSV le faltan columnas imprescindibles: {missing}")

    df = pd.DataFrame(index=raw.index)
    for f in FEATURE_FIELDS:
        if f in found:
            df[f] = pd.to_numeric(raw[found[f]], errors="coerce").replace([np.inf, -np.inf], np.nan)
        else:
            df[f] = np.nan
    if year == 2018:
        df["label"] = raw[found["label"]].map(map_label_2018)
    else:
        df["label"] = raw[found["label"]].map(normalize_label)

    ts_col = raw[found["timestamp"]]
    parsed = {}
    for s in ts_col.dropna().unique():
        try:
            parsed[s] = parse_timestamp_to_ms(str(s), workday_start_hour)
        except ValueError:
            parsed[s] = None
    df["timestamp_ms"] = ts_col.map(parsed)

    report = {"rows": int(len(df)), "missing_features": [f for f in missing if f in FEATURE_FIELDS],
              "year": year, "labels": df["label"].value_counts().to_dict()}
    return df, report


def clean(df, drop_duplicates=True, rare_threshold=100):
    """
    Misma limpieza que el cuaderno: quita filas sin etiqueta o sin hora, elimina duplicados
    exactos (inflan las metricas si quedan repartidos entre entrenamiento y prueba) y agrupa
    en OTHER_ATTACK las clases de ataque con menos de `rare_threshold` filas.
    """
    n0 = len(df)
    df = df.dropna(subset=["label", "timestamp_ms"])
    if drop_duplicates:
        df = df.drop_duplicates(subset=FEATURE_FIELDS + ["label"])
    counts = df["label"].value_counts()
    rare = [c for c, n in counts.items() if c != "BENIGN" and n < rare_threshold]
    if rare:
        df = df.assign(label=df["label"].where(~df["label"].isin(rare), "OTHER_ATTACK"))
    info = {"rows_in": int(n0), "rows_out": int(len(df)), "removed": int(n0 - len(df)), "rare_classes": rare}
    return df.reset_index(drop=True), info
