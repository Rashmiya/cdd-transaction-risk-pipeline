"""Run the pipeline: read CSV -> validate/quarantine -> risk features -> write outputs."""

import argparse
import logging
import os

from pyspark.sql import functions as F

from cdd_pipeline.generate_data import generate_transactions, write_csv
from cdd_pipeline.risk_features import (
    add_structuring_features,
    add_velocity_features,
    flag_high_value,
    summarise_accounts,
)
from cdd_pipeline.schema import TIMESTAMP_FORMAT, TRANSACTION_SCHEMA
from cdd_pipeline.spark_session import get_spark
from cdd_pipeline.validation import validate_transactions

logger = logging.getLogger("cdd_pipeline")


def run(input_path: str, output_dir: str) -> dict:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    raw = spark.read.csv(
        input_path,
        header=True,
        schema=TRANSACTION_SCHEMA,
        timestampFormat=TIMESTAMP_FORMAT,
        mode="PERMISSIVE",
    )

    valid, quarantine = validate_transactions(raw)
    valid.cache()

    featured = add_structuring_features(add_velocity_features(flag_high_value(valid)))
    accounts = summarise_accounts(featured)

    valid.write.mode("overwrite").parquet(os.path.join(output_dir, "valid_transactions"))
    quarantine.write.mode("overwrite").parquet(os.path.join(output_dir, "quarantine"))
    accounts.write.mode("overwrite").parquet(os.path.join(output_dir, "account_risk"))

    stats = {
        "input_rows": raw.count(),
        "valid_rows": valid.count(),
        "quarantined_rows": quarantine.count(),
        "high_risk_accounts": accounts.filter(F.col("risk_level") == "HIGH").count(),
    }
    logger.info("Pipeline finished: %s", stats)
    print("Top accounts by risk score:")
    accounts.orderBy(F.col("risk_score").desc()).show(10, truncate=False)
    print("Quarantine reasons:")
    quarantine.groupBy("quarantine_reason").count().show(truncate=False)
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/transactions.csv")
    parser.add_argument("--output", default="output")
    parser.add_argument("--generate", action="store_true", help="generate synthetic data first")
    args = parser.parse_args()

    if args.generate:
        os.makedirs(os.path.dirname(args.input) or ".", exist_ok=True)
        write_csv(generate_transactions(), args.input)
        logger.info("Generated synthetic data at %s", args.input)

    print(run(args.input, args.output))


if __name__ == "__main__":
    main()
