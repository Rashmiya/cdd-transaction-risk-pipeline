from cdd_pipeline.schema import ALLOWED_CURRENCIES, TRANSACTION_SCHEMA


def test_spark_session_runs(spark):
    assert spark.range(5).count() == 5


def test_schema_has_expected_columns():
    assert TRANSACTION_SCHEMA.fieldNames() == [
        "transaction_id",
        "account_id",
        "counterparty_country",
        "amount",
        "currency",
        "timestamp",
        "channel",
    ]


def test_allowed_currencies():
    assert set(ALLOWED_CURRENCIES) == {"EUR", "USD", "GBP"}
