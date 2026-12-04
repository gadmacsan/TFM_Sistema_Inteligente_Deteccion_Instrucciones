"""
make_json_schema.py - Genera schema_v1.schema.json (JSON Schema, draft 2020-12) a partir de schema_v1.py.

El esquema Python es la unica fuente de verdad; el JSON Schema es el contrato que permite
a cualquier consumidor validar los mensajes sin depender de nuestro codigo.

Uso:  python tools/make_json_schema.py            # escribe schema_v1.schema.json en la raiz
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from schema_v1 import FIELD_TYPES, META_FIELDS, SCHEMA_VERSION  # noqa: E402


def build_schema():
    props = {
        "schema_version": {"const": SCHEMA_VERSION},
        "source_dataset": {"type": "string", "enum": ["cicids2017", "cse-cic-ids2018"]},
        "timestamp_ms": {"type": "integer", "description": "Hora del flujo en ms desde epoch (UTC)"},
    }
    for field, typ in FIELD_TYPES.items():
        # las features pueden ser null: NaN e infinitos del CSV se publican como null
        props[field] = {"type": ["integer", "null"] if typ is int else ["number", "null"]}
    props["label"] = {"type": "string", "description": "Etiqueta normalizada (BENIGN o tipo de ataque)"}
    required = META_FIELDS + ["label"] + list(FIELD_TYPES)
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"https://github.com/gadmacsan/TFM_Sistema_Inteligente_Deteccion_Instrucciones/schema_{SCHEMA_VERSION}",
        "title": f"network-events {SCHEMA_VERSION}",
        "type": "object",
        "properties": props,
        "required": required,
        "additionalProperties": False,
    }


def main():
    out = ROOT / f"schema_{SCHEMA_VERSION}.schema.json"
    out.write_text(json.dumps(build_schema(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Escrito {out} ({len(build_schema()['properties'])} campos)")


if __name__ == "__main__":
    main()
