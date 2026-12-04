"""
split.py - Particion cronologica por clase con embargo (misma logica que el cuaderno).

Cada clase se ordena por tiempo, se corta en bloques contiguos y se asignan con el patron
train, train, train, val, test (60/20/20). Alrededor de cada corte entre bloques de
distinto conjunto se descartan las filas de ESA clase a menos de `embargo_s` del corte.
Las clases con menos de `min_rows_to_split` filas van enteras a entrenamiento.
"""

import numpy as np
import pandas as pd

BLOCK_PATTERN = ["train", "train", "train", "val", "test"]


def chronological_split(df, n_blocks=20, block_pattern=None, min_block_s=300, embargo_s=60,
                        min_rows_to_split=500, require_attacks=True):
    """Devuelve (df_con_columna_split, resumen). Necesita df['label'] y df['timestamp_ms']."""
    pattern = list(block_pattern or BLOCK_PATTERN)
    assert n_blocks % len(pattern) == 0, "n_blocks debe ser multiplo del patron"
    df = df.sort_values("timestamp_ms", kind="stable").reset_index(drop=True)
    n = len(df)
    t_all = df["timestamp_ms"].to_numpy()
    embargo = embargo_s * 1000
    split = np.full(n, "", dtype=object)
    keep = np.ones(n, dtype=bool)
    summary = []

    for cls, idx in df.groupby("label").indices.items():
        idx = np.sort(idx)
        m = len(idx)
        tc = t_all[idx]
        dur_min = (tc[-1] - tc[0]) / 1000 / 60
        if m < min_rows_to_split:
            split[idx] = "train"
            summary.append({"clase": cls, "filas": m, "duracion_min": round(dur_min, 1), "bloques": 0, "filas_embargo": 0})
            continue
        nb = n_blocks if dur_min * 60 / n_blocks >= min_block_s else len(pattern)
        blk = np.minimum(np.arange(m) * nb // m, nb - 1)
        sp = np.array([pattern[b % len(pattern)] for b in blk], dtype=object)
        split[idx] = sp
        cuts = np.flatnonzero((blk[1:] != blk[:-1]) & (sp[1:] != sp[:-1])) + 1
        dropped = np.zeros(m, dtype=bool)
        for j in cuts:
            lo = np.searchsorted(tc, tc[j] - embargo, side="right")
            hi = np.searchsorted(tc, tc[j] + embargo, side="left")
            dropped[lo:hi] = True
        keep[idx[dropped]] = False
        summary.append({"clase": cls, "filas": m, "duracion_min": round(dur_min, 1), "bloques": nb,
                        "filas_embargo": int(dropped.sum())})

    df["split"] = split
    df = df[keep].reset_index(drop=True)
    if require_attacks:
        for name in ("val", "test"):
            if not (df.loc[df.split == name, "label"] != "BENIGN").any():
                raise ValueError(f"El conjunto {name} no tiene ningun ataque: la particion no es valida")
    return df, pd.DataFrame(summary).set_index("clase")
