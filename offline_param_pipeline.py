import os
import time
import logging
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.functions import col, lit, concat

logging.basicConfig(format="%(asctime)s %(levelname)s: %(message)s")
logging.getLogger().setLevel(logging.INFO)

os.environ["TZ"] = "Asia/Almaty"
time.tzset()

spark = (
    SparkSession.builder
    .appName("incremental_param_update")
    .enableHiveSupport()
    .config("spark.sql.shuffle.partitions", 300)
    .getOrCreate()
)

# -------------------------------------------------------------------
# Config placeholders
# -------------------------------------------------------------------

CREDENTIALS_FILE = os.getenv("DB_CREDENTIALS_FILE", "path/to/credentials.json")
TARGET_TABLE = os.getenv("TARGET_TABLE", "database.target_table")


def read_database_connection(credentials_file):
    """
    Reads database credentials from a JSON file.

    Expected JSON fields:
    {
      "url": "...",
      "username": "...",
      "password": "..."
    }
    """
    return spark.read.json(credentials_file).first()


def read_from_database(query, jdbc_url, connection):
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("user", connection.username)
        .option("password", connection.password)
        .option("query", query)
        .option("driver", "oracle.jdbc.OracleDriver")
        .load()
    )


connection = read_database_connection(CREDENTIALS_FILE)


def normalize_msisdn(df):
    return df.withColumn(
        "msisdn",
        F.when(
            (col("msisdn").startswith("7")) & (F.length(col("msisdn")) == 10),
            concat(lit("7"), col("msisdn")),
        ).otherwise(col("msisdn")),
    )


def get_hour_range():
    return concat(
        F.date_format(F.current_timestamp() - F.expr("INTERVAL 1 HOUR"), "HH"),
        lit("-"),
        F.date_format(F.current_timestamp(), "HH"),
    )


def merge_with_existing(df_existing, df_update, flag_value):
    """
    Merges incoming updates with existing records.

    Logic:
    - Normalize IDs
    - Update records that already exist
    - Keep old records that are not in the update
    - Add new records
    - Deduplicate by msisdn
    """

    norm_existing = normalize_msisdn(df_existing)
    norm_update = normalize_msisdn(df_update)

    hour_range = get_hour_range()

    updated_existing = (
        norm_existing.join(norm_update, on="msisdn", how="inner")
        .select(norm_existing.msisdn.alias("msisdn"))
        .withColumn("source_flag", lit(flag_value))
        .withColumn("last_load_time", hour_range)
    )

    remaining_old = norm_existing.join(
        norm_update.select("msisdn"),
        on="msisdn",
        how="left_anti",
    )

    new_rows = (
        norm_update.join(
            norm_existing.select("msisdn"),
            on="msisdn",
            how="left_anti",
        )
        .withColumn("source_flag", lit(flag_value))
        .withColumn("last_load_time", hour_range)
    )

    return (
        updated_existing
        .unionByName(remaining_old)
        .unionByName(new_rows)
        .dropDuplicates(["msisdn"])
    )


def get_primary_update():
    query = """
        SELECT primary_identifier AS msisdn
        FROM source_schema.source_table
        WHERE event_timestamp >= trunc(sysdate,'hh') - 1/24
          AND event_timestamp < trunc(sysdate,'hh')
          AND event_type IN (1, 2)
          AND status = 'ACTIVE'
        GROUP BY primary_identifier
    """

    return read_from_database(query, connection.url, connection)


def get_secondary_update():
    query = """
        SELECT secondary_identifier AS msisdn
        FROM source_schema.source_table
        WHERE event_timestamp >= trunc(sysdate,'hh') - 1/24
          AND event_timestamp < trunc(sysdate,'hh')
          AND event_type IN (3, 4, 5)
          AND status = 'ACTIVE'
        GROUP BY secondary_identifier
    """

    return read_from_database(query, connection.url, connection)


def update_table(target_table):
    df_existing = spark.table(target_table)

    primary_update = get_primary_update()
    secondary_update = get_secondary_update()

    df_primary = merge_with_existing(
        df_existing.filter(col("source_flag") == 1),
        primary_update,
        1,
    )

    df_secondary = merge_with_existing(
        df_existing.filter(col("source_flag") == 0),
        secondary_update,
        0,
    )

    final_df = (
        df_primary
        .unionByName(df_secondary)
        .dropDuplicates(["msisdn"])
    )

    final_df.write.mode("overwrite").format("parquet").saveAsTable(target_table)

    logging.info("Target table updated successfully.")


if __name__ == "__main__":
    update_table(TARGET_TABLE)
    spark.stop()