from hotpath.mapping_2018 import field_for_column, map_label_2018
from schema_v1 import FEATURE_FIELDS
from conftest import COLS_2017, COLS_2018


def test_every_column_of_both_years_maps_to_its_field():
    for cols in (COLS_2017, COLS_2018):
        for field, col in cols.items():
            assert field_for_column(col) == field


def test_all_fields_covered():
    assert set(COLS_2018) == set(FEATURE_FIELDS) == set(COLS_2017)


def test_labels():
    assert map_label_2018("DoS attacks-Hulk") == "DoS Hulk"
    assert map_label_2018("DoS attacks-SlowHTTPTest") == "DoS Slowhttptest"
    assert map_label_2018("Benign") == "BENIGN"
    assert map_label_2018("Etiqueta nueva") == "Etiqueta nueva"
