"""
mapping_2018.py - Mapeo de CSE-CIC-IDS2018 a schema_v1.

CSE-CIC-IDS2018 usa el mismo extractor (CICFlowMeter) que CICIDS2017 pero con nombres de
columna abreviados ('Tot Fwd Pkts' en lugar de 'Total Fwd Packets'). Para no depender de
una version concreta del CSV, cada campo del esquema tiene una lista de alias y los
nombres se comparan NORMALIZADOS (minusculas y sin signos). Si falta una columna, el
cargador lo avisa y la deja a null; no se inventa ningun valor.

Las etiquetas de ataque de 2018 se traducen a las de 2017 para poder compararlas con las
clases con las que se entreno el modelo. Las etiquetas sin equivalente se conservan tal
cual y se informan aparte (el modelo no puede acertarlas).
"""

import re

# campo de schema_v1 -> nombres posibles de la columna (2017 y 2018)
ALIASES = {
    "dst_port": ["Destination Port", "Dst Port"],
    "protocol": ["Protocol"],
    "flow_duration": ["Flow Duration"],
    "tot_fwd_pkts": ["Total Fwd Packets", "Tot Fwd Pkts"],
    "tot_bwd_pkts": ["Total Backward Packets", "Tot Bwd Pkts"],
    "totlen_fwd_pkts": ["Total Length of Fwd Packets", "TotLen Fwd Pkts"],
    "totlen_bwd_pkts": ["Total Length of Bwd Packets", "TotLen Bwd Pkts"],
    "flow_byts_s": ["Flow Bytes/s", "Flow Byts/s"],
    "flow_pkts_s": ["Flow Packets/s", "Flow Pkts/s"],
    "fwd_pkt_len_mean": ["Fwd Packet Length Mean", "Fwd Pkt Len Mean"],
    "fwd_pkt_len_std": ["Fwd Packet Length Std", "Fwd Pkt Len Std"],
    "bwd_pkt_len_mean": ["Bwd Packet Length Mean", "Bwd Pkt Len Mean"],
    "bwd_pkt_len_std": ["Bwd Packet Length Std", "Bwd Pkt Len Std"],
    "pkt_len_mean": ["Packet Length Mean", "Pkt Len Mean"],
    "pkt_len_std": ["Packet Length Std", "Pkt Len Std"],
    "flow_iat_mean": ["Flow IAT Mean"],
    "flow_iat_std": ["Flow IAT Std"],
    "syn_flag_cnt": ["SYN Flag Count", "SYN Flag Cnt"],
    "ack_flag_cnt": ["ACK Flag Count", "ACK Flag Cnt"],
    "rst_flag_cnt": ["RST Flag Count", "RST Flag Cnt"],
    "fin_flag_cnt": ["FIN Flag Count", "FIN Flag Cnt"],
    "down_up_ratio": ["Down/Up Ratio"],
    "init_fwd_win_byts": ["Init_Win_bytes_forward", "Init Fwd Win Byts"],
    "init_bwd_win_byts": ["Init_Win_bytes_backward", "Init Bwd Win Byts"],
    "active_mean": ["Active Mean"],
    "idle_mean": ["Idle Mean"],
    "label": ["Label"],
    "timestamp": ["Timestamp"],
}

# etiqueta de 2018 -> etiqueta equivalente de 2017
LABELS_2018_TO_2017 = {
    "benign": "BENIGN",
    "dos attacks-hulk": "DoS Hulk",
    "dos attacks-goldeneye": "DoS GoldenEye",
    "dos attacks-slowloris": "DoS slowloris",
    "dos attacks-slowhttptest": "DoS Slowhttptest",
    "ddos attacks-loic-http": "DDoS",
    "ddos attack-loic-udp": "DDoS",
    "ddos attack-hoic": "DDoS",
    "bot": "Bot",
    "infilteration": "Infiltration",
    "infiltration": "Infiltration",
    "ssh-bruteforce": "SSH-Patator",
    "ftp-bruteforce": "FTP-Patator",
    "brute force -web": "Web Attack - Brute Force",
    "brute force -xss": "Web Attack - XSS",
    "sql injection": "Web Attack - Sql Injection",
}


def norm(name):
    """Normaliza un nombre de columna: minusculas y solo letras y digitos."""
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


_NORM_TO_FIELD = {norm(a): f for f, names in ALIASES.items() for a in names}


def field_for_column(column):
    """Campo de schema_v1 (o 'label'/'timestamp') al que corresponde una columna, o None."""
    return _NORM_TO_FIELD.get(norm(column))


def map_label_2018(raw):
    """Traduce una etiqueta de 2018 a su equivalente de 2017; si no hay, la devuelve limpia."""
    if raw is None:
        return None
    s = " ".join(str(raw).split())
    return LABELS_2018_TO_2017.get(s.lower(), s)
