import csv

from cdd_pipeline.generate_data import FIELDS, generate_transactions, write_csv


def test_same_seed_gives_same_data():
    assert generate_transactions(seed=1) == generate_transactions(seed=1)


def test_different_seed_gives_different_data():
    assert generate_transactions(seed=1) != generate_transactions(seed=2)


def test_bad_rows_are_injected():
    rows = generate_transactions(n_normal=100, n_high_value=2, n_bursts=1)
    assert any(r["transaction_id"] == "" for r in rows)
    assert any(float(r["amount"]) < 0 for r in rows)
    assert any(r["currency"] == "XXX" for r in rows)


def test_write_csv_roundtrip(tmp_path):
    rows = generate_transactions(n_normal=10, n_high_value=1, n_bursts=1)
    path = tmp_path / "tx.csv"
    write_csv(rows, str(path))
    with open(path, newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == FIELDS
        assert len(list(reader)) == len(rows)
