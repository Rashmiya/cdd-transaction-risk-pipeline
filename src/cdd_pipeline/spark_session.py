import os
from pathlib import Path

from pyspark.sql import SparkSession

LOG4J_CONFIG = Path(__file__).with_name("log4j2.properties")


def get_spark(app_name: str = "cdd-transaction-risk-pipeline") -> SparkSession:
    """Create or reuse a small local Spark session.

    Settings are kept small so the pipeline and the tests run quickly on a laptop or CI runner.
    The session time zone is fixed to UTC so results do not depend on the machine.
    """
    # Local mode only: bind Spark to the loopback address. This avoids the
    # "hostname resolves to a loopback address" warning. It must be set before
    # the JVM starts, so it is set here, before the session is created.

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    # Point Spark's logger at our config file (quieter startup).
    log4j_option = f"-Dlog4j2.configurationFile={LOG4J_CONFIG.as_uri()}"

    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.extraJavaOptions", log4j_option)
        .getOrCreate()
    )
