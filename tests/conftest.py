import csv
import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parent.parent
for p in (ROOT, ROOT / "evaluation", ROOT / "monitor"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from schema_v1 import FEATURE_FIELDS  # noqa: E402

COLS_2017 = {  # campo -> cabecera de CICIDS2017 (con los espacios iniciales que traen los CSV)
    "dst_port": " Destination Port", "protocol": " Protocol", "flow_duration": " Flow Duration",
    "tot_fwd_pkts": " Total Fwd Packets", "tot_bwd_pkts": " Total Backward Packets",
    "totlen_fwd_pkts": "Total Length of Fwd Packets", "totlen_bwd_pkts": " Total Length of Bwd Packets",
    "flow_byts_s": "Flow Bytes/s", "flow_pkts_s": " Flow Packets/s",
    "fwd_pkt_len_mean": " Fwd Packet Length Mean", "fwd_pkt_len_std": " Fwd Packet Length Std",
    "bwd_pkt_len_mean": " Bwd Packet Length Mean", "bwd_pkt_len_std": " Bwd Packet Length Std",
    "pkt_len_mean": " Packet Length Mean", "pkt_len_std": " Packet Length Std",
    "flow_iat_mean": " Flow IAT Mean", "flow_iat_std": " Flow IAT Std",
    "syn_flag_cnt": " SYN Flag Count", "ack_flag_cnt": " ACK Flag Count", "rst_flag_cnt": " RST Flag Count",
    "fin_flag_cnt": "FIN Flag Count", "down_up_ratio": " Down/Up Ratio",
    "init_fwd_win_byts": "Init_Win_bytes_forward", "init_bwd_win_byts": " Init_Win_bytes_backward",
    "active_mean": "Active Mean", "idle_mean": " Idle Mean",
}
COLS_2018 = {
    "dst_port": "Dst Port", "protocol": "Protocol", "flow_duration": "Flow Duration",
    "tot_fwd_pkts": "Tot Fwd Pkts", "tot_bwd_pkts": "Tot Bwd Pkts", "totlen_fwd_pkts": "TotLen Fwd Pkts",
    "totlen_bwd_pkts": "TotLen Bwd Pkts", "flow_byts_s": "Flow Byts/s", "flow_pkts_s": "Flow Pkts/s",
    "fwd_pkt_len_mean": "Fwd Pkt Len Mean", "fwd_pkt_len_std": "Fwd Pkt Len Std",
    "bwd_pkt_len_mean": "Bwd Pkt Len Mean", "bwd_pkt_len_std": "Bwd Pkt Len Std",
    "pkt_len_mean": "Pkt Len Mean", "pkt_len_std": "Pkt Len Std",
    "flow_iat_mean": "Flow IAT Mean", "flow_iat_std": "Flow IAT Std",
    "syn_flag_cnt": "SYN Flag Cnt", "ack_flag_cnt": "ACK Flag Cnt", "rst_flag_cnt": "RST Flag Cnt",
    "fin_flag_cnt": "FIN Flag Cnt", "down_up_ratio": "Down/Up Ratio",
    "init_fwd_win_byts": "Init Fwd Win Byts", "init_bwd_win_byts": "Init Bwd Win Byts",
    "active_mean": "Active Mean", "idle_mean": "Idle Mean",
}


def synthetic_rows(n=3000, seed=0, attack_label="DoS Hulk"):
    """Filas separables: el ataque tiene muchos paquetes y flags SYN. Un ataque cada 4 filas, por rafagas."""
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        attack = (i // 50) % 4 == 3   # rafagas de 50 filas
        base = {f: float(abs(rng.normal(10, 3))) for f in FEATURE_FIELDS}
        if attack:
            base["tot_fwd_pkts"] += 200
            base["syn_flag_cnt"] += 40
        base["protocol"] = 6.0
        rows.append((base, attack_label if attack else "BENIGN"))
    return rows


def write_csv(path, rows, cols, label_col="Label", ts_col="Timestamp", ts_fmt=None, start_epoch=1499270400):
    from datetime import datetime, timezone
    ts_fmt = ts_fmt or "%d/%m/%Y %H:%M:%S"
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([cols[c] for c in FEATURE_FIELDS] + [ts_col, label_col])
        for i, (feat, label) in enumerate(rows):
            ts = datetime.fromtimestamp(start_epoch + i, tz=timezone.utc).strftime(ts_fmt)
            w.writerow([feat[c] for c in FEATURE_FIELDS] + [ts, label])
    return path


@pytest.fixture
def csv2017(tmp_path):
    rows = synthetic_rows(3000)
    # una fila con Infinity y otra con NaN, como los CSV reales
    rows[5][0]["flow_byts_s"] = float("inf")
    rows[6][0]["flow_pkts_s"] = float("nan")
    return write_csv(tmp_path / "wed.csv", rows, COLS_2017, label_col=" Label")


@pytest.fixture
def csv2018(tmp_path):
    rows = synthetic_rows(1200, seed=1, attack_label="DoS attacks-Hulk")
    return write_csv(tmp_path / "fri2018.csv", rows, COLS_2018, start_epoch=1518739200)
