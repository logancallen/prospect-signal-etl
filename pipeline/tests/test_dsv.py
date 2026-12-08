import pytest

from prospect_signal.counties import is_target_district
from prospect_signal.dsv import SchemaError, filter_rows, iter_rows

SAMPLE = [
    "OIL_GAS_CODE}DISTRICT_NO}LEASE_NO}CYCLE_YEAR_MONTH}LEASE_OIL_PROD_VOL\n",
    "O}09}12345}199301}410\n",
    "O}08}55555}199301}9000\n",
    "\n",
    "O}7B}00777}202601}12\r\n",
]


def test_reads_rows_by_header():
    rows = list(iter_rows(SAMPLE))
    assert len(rows) == 3
    assert rows[0]["LEASE_NO"] == "12345"
    assert rows[2]["LEASE_OIL_PROD_VOL"] == "12"


def test_filter_keeps_only_target_districts_and_counts():
    counts = {}
    kept = list(
        filter_rows(
            iter_rows(SAMPLE, required=["DISTRICT_NO"]),
            lambda r: is_target_district(r["DISTRICT_NO"]),
            counts,
        )
    )
    assert [r["LEASE_NO"] for r in kept] == ["12345", "00777"]
    assert counts == {"read": 3, "kept": 2}


def test_missing_column_fails_loudly():
    with pytest.raises(SchemaError):
        list(iter_rows(SAMPLE, required=["NOT_A_COLUMN"]))


def test_malformed_row_fails_loudly():
    with pytest.raises(SchemaError):
        list(iter_rows(SAMPLE[:1] + ["O}09}1\n"]))


def test_empty_file_fails_loudly():
    with pytest.raises(SchemaError):
        list(iter_rows([]))
