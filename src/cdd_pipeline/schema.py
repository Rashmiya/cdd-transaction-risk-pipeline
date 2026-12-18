from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("account_id", StringType(), True),
        StructField("counterparty_country", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("channel", StringType(), True),
    ]
)

TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"

ALLOWED_CURRENCIES = ["EUR", "USD", "GBP"]
