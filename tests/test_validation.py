from datetime import datetime

from cdd_pipeline.validation import validate_transactions


def reasons(quarantine):
    return {row["transaction_id"]: row["quarantine_reason"] for row in quarantine.collect()}


def test_valid_row_passes(make_df):
    valid, quarantine = validate_transactions(make_df([{"transaction_id": "T1"}]))
    assert valid.count() == 1
    assert quarantine.count() == 0


def test_missing_transaction_id_is_quarantined(make_df):
    _, quarantine = validate_transactions(make_df([{"transaction_id": None}]))
    assert quarantine.collect()[0]["quarantine_reason"] == "missing_transaction_id"


def test_negative_and_zero_amounts_are_quarantined(make_df):
    df = make_df(
        [
            {"transaction_id": "NEG", "amount": -5.0},
            {"transaction_id": "ZERO", "amount": 0.0},
            {"transaction_id": "NULL", "amount": None},
        ]
    )
    valid, quarantine = validate_transactions(df)
    assert valid.count() == 0
    assert set(reasons(quarantine).values()) == {"invalid_amount"}


def test_invalid_currency_is_quarantined(make_df):
    _, quarantine = validate_transactions(make_df([{"transaction_id": "C", "currency": "XXX"}]))
    assert reasons(quarantine) == {"C": "invalid_currency"}


def test_missing_timestamp_is_quarantined(make_df):
    _, quarantine = validate_transactions(make_df([{"transaction_id": "TS", "timestamp": None}]))
    assert reasons(quarantine) == {"TS": "invalid_timestamp"}


def test_duplicate_transaction_id_keeps_earliest(make_df):
    df = make_df(
        [
            {"transaction_id": "D", "timestamp": datetime(2026, 11, 1, 9, 0, 0)},
            {"transaction_id": "D", "timestamp": datetime(2026, 11, 1, 10, 0, 0)},
        ]
    )
    valid, quarantine = validate_transactions(df)
    assert valid.count() == 1
    assert valid.collect()[0]["timestamp"] == datetime(2026, 11, 1, 9, 0, 0)
    assert reasons(quarantine) == {"D": "duplicate_transaction_id"}


def test_every_input_row_lands_in_exactly_one_output(make_df):
    df = make_df(
        [
            {"transaction_id": "OK1"},
            {"transaction_id": "OK2"},
            {"transaction_id": "BAD", "amount": -1.0},
            {"transaction_id": "OK1"},  # duplicate
        ]
    )
    valid, quarantine = validate_transactions(df)
    assert valid.count() + quarantine.count() == df.count()
