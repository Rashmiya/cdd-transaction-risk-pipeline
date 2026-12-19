from datetime import datetime

import pytest

from cdd_pipeline.schema import TRANSACTION_SCHEMA
from cdd_pipeline.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("cdd-tests")
    yield session
    session.stop()


@pytest.fixture
def make_df(spark):
    """Build a transactions DataFrame from simple dicts; missing keys get default values."""

    def _make(rows):
        records = [
            (
                r.get("transaction_id", "T1"),
                r.get("account_id", "A1"),
                r.get("counterparty_country", "NL"),
                r.get("amount", 100.0),
                r.get("currency", "EUR"),
                r.get("timestamp", datetime(2026, 11, 1, 12, 0, 0)),
                r.get("channel", "online"),
            )
            for r in rows
        ]
        return spark.createDataFrame(records, schema=TRANSACTION_SCHEMA)

    return _make
