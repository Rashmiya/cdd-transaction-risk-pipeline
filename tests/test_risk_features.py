from datetime import datetime, timedelta

from cdd_pipeline.risk_features import (
    add_structuring_features,
    add_velocity_features,
    flag_high_value,
    summarise_accounts,
)

T0 = datetime(2026, 11, 1, 12, 0, 0)


def by_id(df, column):
    return {row["transaction_id"]: row[column] for row in df.collect()}


def test_high_value_threshold_boundary(make_df):
    df = make_df(
        [
            {"transaction_id": "BELOW", "amount": 9999.99},
            {"transaction_id": "EQUAL", "amount": 10_000.0},
            {"transaction_id": "ABOVE", "amount": 25_000.0},
        ]
    )
    flags = by_id(flag_high_value(df), "is_high_value")
    assert flags == {"BELOW": False, "EQUAL": True, "ABOVE": True}


def test_velocity_alert_triggers_on_fifth_transaction_in_window(make_df):
    rows = [
        {"transaction_id": f"T{i}", "timestamp": T0 + timedelta(minutes=i * 5)} for i in range(5)
    ]
    result = add_velocity_features(make_df(rows))
    alerts = by_id(result, "is_velocity_alert")
    assert alerts["T3"] is False  # only 4 transactions so far
    assert alerts["T4"] is True  # 5th within the hour


def test_transactions_spread_over_time_do_not_alert(make_df):
    rows = [
        {"transaction_id": f"T{i}", "timestamp": T0 + timedelta(hours=i * 2)} for i in range(6)
    ]
    result = add_velocity_features(make_df(rows))
    assert not any(by_id(result, "is_velocity_alert").values())


def test_velocity_is_counted_per_account(make_df):
    rows = [
        {
            "transaction_id": f"T{i}",
            "account_id": f"A{i % 2}",
            "timestamp": T0 + timedelta(minutes=i),
        }
        for i in range(8)
    ]  # 8 transactions, but only 4 per account
    result = add_velocity_features(make_df(rows))
    assert not any(by_id(result, "is_velocity_alert").values())


def test_account_summary_score_and_level(make_df):
    burst = [
        {"transaction_id": f"B{i}", "account_id": "RISKY", "timestamp": T0 + timedelta(minutes=i)}
        for i in range(5)
    ]
    big = [
        {
            "transaction_id": "BIG",
            "account_id": "RISKY",
            "amount": 20_000.0,
            "timestamp": T0 + timedelta(minutes=10),
        }
    ]
    calm = [{"transaction_id": "CALM", "account_id": "QUIET", "amount": 40.0}]
    featured = add_structuring_features(
        add_velocity_features(flag_high_value(make_df(burst + big + calm)))
    )
    summary = {row["account_id"]: row for row in summarise_accounts(featured).collect()}

    assert summary["QUIET"]["risk_score"] == 0
    assert summary["QUIET"]["risk_level"] == "LOW"
    # 1 high-value transfer (3 points) + velocity alerts on the 5th and 6th transactions (2 each)
    assert summary["RISKY"]["high_value_count"] == 1
    assert summary["RISKY"]["velocity_alert_count"] == 2
    assert summary["RISKY"]["risk_score"] == 7
    assert summary["RISKY"]["risk_level"] == "MEDIUM"



def test_near_threshold_band_boundaries(make_df):
    df = make_df(
        [
            {"transaction_id": "LOW", "amount": 7999.99},
            {"transaction_id": "BAND_START", "amount": 8000.0},
            {"transaction_id": "BAND_END", "amount": 9999.99},
            {"transaction_id": "HIGH", "amount": 10_000.0},
        ]
    )
    flags = by_id(add_structuring_features(df), "is_near_threshold")
    assert flags == {"LOW": False, "BAND_START": True, "BAND_END": True, "HIGH": False}


def test_structuring_alert_on_third_near_threshold_in_24h(make_df):
    rows = [
        {"transaction_id": f"S{i}", "amount": 9_500.0, "timestamp": T0 + timedelta(hours=i * 4)}
        for i in range(3)
    ]
    alerts = by_id(add_structuring_features(make_df(rows)), "is_structuring_alert")
    assert alerts == {"S0": False, "S1": False, "S2": True}


def test_near_threshold_transactions_far_apart_do_not_alert(make_df):
    rows = [
        {"transaction_id": f"S{i}", "amount": 9_500.0, "timestamp": T0 + timedelta(hours=i * 25)}
        for i in range(4)
    ]
    result = add_structuring_features(make_df(rows))
    assert not any(by_id(result, "is_structuring_alert").values())


def test_small_amounts_never_count_as_structuring(make_df):
    rows = [
        {"transaction_id": f"S{i}", "amount": 500.0, "timestamp": T0 + timedelta(minutes=i)}
        for i in range(6)
    ]
    result = add_structuring_features(make_df(rows))
    assert not any(by_id(result, "is_structuring_alert").values())


def test_structuring_is_counted_per_account(make_df):
    rows = [
        {
            "transaction_id": f"S{i}",
            "account_id": f"A{i % 2}",
            "amount": 9_000.0,
            "timestamp": T0 + timedelta(hours=i),
        }
        for i in range(4)
    ]  # 4 near-threshold transactions, but only 2 per account
    result = add_structuring_features(make_df(rows))
    assert not any(by_id(result, "is_structuring_alert").values())


def test_structuring_adds_to_account_risk_score(make_df):
    rows = [
        {
            "transaction_id": f"S{i}",
            "account_id": "SPLITTER",
            "amount": 9_500.0,
            "timestamp": T0 + timedelta(hours=i),
        }
        for i in range(4)
    ]
    featured = add_structuring_features(add_velocity_features(flag_high_value(make_df(rows))))
    row = summarise_accounts(featured).collect()[0]
    assert row["high_value_count"] == 0
    assert row["structuring_alert_count"] == 2  # the 3rd and 4th transactions
    assert row["risk_score"] == 8
    assert row["risk_level"] == "MEDIUM"