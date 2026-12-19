from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cdd_pipeline.schema import ALLOWED_CURRENCIES


def validate_transactions(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split transactions into (valid, quarantine).

    Rows that break a rule are not dropped silently. They go to the quarantine
    DataFrame with a quarantine_reason so that someone can investigate them.
    The first rule that fails decides the reason.
    Every input row ends up in exactly one of the two outputs.
    """
    reason = (
        F.when(F.col("transaction_id").isNull() | (F.col("transaction_id") == ""),
               "missing_transaction_id")
        .when(F.col("account_id").isNull(), "missing_account_id")
        .when(F.col("timestamp").isNull(), "invalid_timestamp")
        .when(F.col("amount").isNull() | (F.col("amount") <= 0), "invalid_amount")
        .when(F.col("currency").isNull() | ~F.col("currency").isin(*ALLOWED_CURRENCIES),
              "invalid_currency")
    )

    flagged = df.withColumn("quarantine_reason", reason)
    rejected = flagged.filter(F.col("quarantine_reason").isNotNull())
    clean = flagged.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")

    # Duplicate transaction ids: keep the earliest row, quarantine the rest.
    window = Window.partitionBy("transaction_id").orderBy("timestamp")
    ranked = clean.withColumn("_rank", F.row_number().over(window))
    valid = ranked.filter(F.col("_rank") == 1).drop("_rank")
    duplicates = (
        ranked.filter(F.col("_rank") > 1)
        .drop("_rank")
        .withColumn("quarantine_reason", F.lit("duplicate_transaction_id"))
    )

    return valid, rejected.unionByName(duplicates)
