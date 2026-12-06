import pytest

from schema_v1 import (ALL_FIELDS, FEATURE_FIELDS, coerce, normalize_label, parse_timestamp_to_ms)


def test_schema_has_30_fields_and_26_features():
    assert len(ALL_FIELDS) == 30
    assert len(FEATURE_FIELDS) == 26


@pytest.mark.parametrize("raw", ["Infinity", "-Infinity", "NaN", "", "abc", None])
def test_coerce_non_numeric_is_none(raw):
    assert coerce("flow_byts_s", raw) is None


def test_coerce_types():
    assert coerce("dst_port", "443.0") == 443 and isinstance(coerce("dst_port", "443.0"), int)
    assert isinstance(coerce("flow_pkts_s", "3"), float)


def test_normalize_label():
    assert normalize_label("Benign") == "BENIGN"
    assert normalize_label("Web Attack � Brute Force") == "Web Attack - Brute Force"


def test_timestamp_afternoon_fix():
    morning = parse_timestamp_to_ms("5/7/2017 10:30", 8)
    afternoon = parse_timestamp_to_ms("5/7/2017 1:05", 8)
    assert afternoon - morning == int(2.5 * 3600 * 1000) + 5 * 60 * 1000 - 0 or afternoon > morning
    # con AM/PM explicito no se corrige
    assert parse_timestamp_to_ms("5/7/2017 1:05:00 AM", 8) < morning
    with pytest.raises(ValueError):
        parse_timestamp_to_ms("no es una fecha")
