import numpy as np
import pandas as pd
import pytest

from hotpath.dataset import clean, load_flows
from hotpath.split import chronological_split


def test_load_2017_handles_inf_nan_and_labels(csv2017):
    df, rep = load_flows(csv2017, year=2017)
    assert rep["missing_features"] == []
    assert df["flow_byts_s"].isna().sum() >= 1 and df["flow_pkts_s"].isna().sum() >= 1
    assert set(df["label"]) == {"BENIGN", "DoS Hulk"}
    assert df["timestamp_ms"].notna().all()


def test_load_2018_maps_columns_and_labels(csv2018):
    df, rep = load_flows(csv2018, year=2018)
    assert rep["missing_features"] == []
    assert set(df["label"]) == {"BENIGN", "DoS Hulk"}


def test_load_rejects_csv_without_label(tmp_path):
    p = tmp_path / "x.csv"
    p.write_text("a,b\n1,2\n")
    with pytest.raises(ValueError):
        load_flows(p)


def test_clean_drops_duplicates_and_groups_rare(csv2017):
    df, _ = load_flows(csv2017)
    dup = df.iloc[:10].copy()
    df2 = pd.concat([df, dup], ignore_index=True)
    out, info = clean(df2)
    assert info["removed"] >= 10
    df3 = df.copy()
    df3.loc[df3.index[:20], "label"] = "Rara"
    out, info = clean(df3, rare_threshold=100)
    assert "OTHER_ATTACK" in set(out["label"]) and info["rare_classes"] == ["Rara"]


def test_split_is_chronological_per_class_without_leakage(csv2017):
    df, _ = load_flows(csv2017)
    df, _ = clean(df)
    out, summary = chronological_split(df, n_blocks=5, min_block_s=1, embargo_s=5, min_rows_to_split=100)
    assert set(out["split"]) <= {"train", "val", "test"}
    for cls in out["label"].unique():
        c = out[out.label == cls]
        tr, te = c[c.split == "train"]["timestamp_ms"], c[c.split == "test"]["timestamp_ms"]
        # el embargo garantiza que ninguna fila de test queda a menos de 5 s de una de entrenamiento
        if len(tr) and len(te):
            gap = np.abs(te.to_numpy()[:, None] - tr.to_numpy()[None, :]).min(axis=1) if len(tr) * len(te) < 4e6 else None
            if gap is not None:
                assert gap.min() >= 5000
    assert (out.loc[out.split == "test", "label"] != "BENIGN").any()


def test_split_fails_without_attacks_in_test(csv2017):
    df, _ = load_flows(csv2017)
    df["label"] = "BENIGN"
    with pytest.raises(ValueError):
        chronological_split(df, n_blocks=5, min_block_s=1, embargo_s=0, min_rows_to_split=100)
