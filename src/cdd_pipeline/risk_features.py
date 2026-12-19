"""Rule-based risk features.

The thresholds below are illustrative values chosen for this demo project.
They are NOT real bank rules. They are named constants so they are easy to find,
change and test.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

HIGH_VALUE_THRESHOLD = 10_000.0  # amount at or above this is flagged
VELOCITY_WINDOW_SECONDS = 3600  # look-back window per account (1 hour)
VELOCITY_THRESHOLD = 5  # this many transactions in the window triggers an alert

HIGH_RISK_SCORE = 10
MEDIUM_RISK_SCORE = 3


def flag_high_value(df: DataFrame, threshold: float = HIGH_VALUE_THRESHOLD) -> DataFrame:
    """Add is_high_value: True when the amount is at or above the threshold."""
    return df.withColumn("is_high_value", F.col("amount") >= threshold)


def add_velocity_features(
    df: DataFrame,
    window_seconds: int = VELOCITY_WINDOW_SECONDS,
    threshold: int = VELOCITY_THRESHOLD,
) -> DataFrame:
    """Add txn_count_window and is_velocity_alert.

    For each transaction we count that account's transactions in the preceding
    window_seconds (including the transaction itself). If the count reaches
    threshold the transaction is flagged.
    """
    window = (
        Window.partitionBy("account_id")
        .orderBy(F.col("timestamp").cast("long"))
        .rangeBetween(-window_seconds, 0)
    )
    return df.withColumn("txn_count_window", F.count("transaction_id").over(window)).withColumn(
        "is_velocity_alert", F.col("txn_count_window") >= threshold
    )


def summarise_accounts(df: DataFrame) -> DataFrame:
    """One row per account with simple counts and an explainable risk score.

    risk_score = 3 * high_value_count + 2 * velocity_alert_count
    """
    summary = df.groupBy("account_id").agg(
        F.count("*").alias("txn_count"),
        F.round(F.sum("amount"), 2).alias("total_amount"),
        F.sum(F.col("is_high_value").cast("int")).alias("high_value_count"),
        F.sum(F.col("is_velocity_alert").cast("int")).alias("velocity_alert_count"),
        F.max("txn_count_window").alias("max_txns_in_window"),
    )
    summary = summary.withColumn(
        "risk_score", 3 * F.col("high_value_count") + 2 * F.col("velocity_alert_count")
    )
    return summary.withColumn(
        "risk_level",
        F.when(F.col("risk_score") >= HIGH_RISK_SCORE, "HIGH")
        .when(F.col("risk_score") >= MEDIUM_RISK_SCORE, "MEDIUM")
        .otherwise("LOW"),
    )
