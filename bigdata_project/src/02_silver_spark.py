"""Step 2 - bronze CSV to the silver Iceberg table, with Spark, registered in Polaris.

    spark-submit --driver-memory 1g --packages "$ICEBERG_PACKAGE" src/02_silver_spark.py

Reads the raw CSV files from S3, applies the cleaning rules, logs how many rows each rule removes,
and writes two Iceberg tables in the Polaris catalog, namespace `tennis`:
    tennis.silver_matches   one row per completed match with a known favourite
    tennis.quality_report   number of rows removed by each rule
The quality report is also written as a CSV file in the processed layer.
"""

import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ["LAB_BUCKET_NAME"]
RAW = f"s3a://{BUCKET}/bigdata_project/raw/atp/atp_matches_*.csv"
QUALITY_CSV = f"s3a://{BUCKET}/bigdata_project/processed/quality_report"

# Cleaning rules, applied in this order. A row is counted against the first rule it breaks.
RULES = lambda: [  # built lazily: Spark 4 needs an active session for F.col
    ("missing_surface", F.col("surface").isNull()),
    ("davis_cup", F.col("tourney_level") == "D"),
    ("walkover", F.col("score").rlike("(?i)W/O")),
    ("retirement", F.col("score").rlike("(?i)RET")),
    ("default", F.col("score").rlike("(?i)DEF")),
    ("missing_rank", F.col("winner_rank").isNull() | F.col("loser_rank").isNull()),
]


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("bigdata-project-silver")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.polaris.type", "rest")
        .config("spark.sql.catalog.polaris.uri", f"{os.environ['POLARIS_URI']}/api/catalog")
        .config("spark.sql.catalog.polaris.warehouse", os.environ["POLARIS_CATALOG"])
        .config("spark.sql.catalog.polaris.credential", os.environ["POLARIS_DEV_CREDENTIAL"])
        .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
        .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        .getOrCreate()
    )


def read_bronze(spark: SparkSession) -> DataFrame:
    """Read every column as a string, as in the raw files, and keep the season of the file name.

    The season comes from the file name and not from tourney_date: the first tournaments of a season
    start on the last Monday of December and are dated from the previous year.
    """
    return (
        spark.read.option("header", True).csv(RAW)
        .withColumn("season", F.regexp_extract(F.input_file_name(), r"atp_matches_(\d{4})\.csv", 1).cast("int"))
    )


def apply_rules(bronze: DataFrame):
    """Return the kept rows and the number of rows removed by each rule."""
    rule_name = F.lit(None).cast("string")
    for name, condition in reversed(RULES()):
        rule_name = F.when(condition, F.lit(name)).otherwise(rule_name)
    flagged = bronze.withColumn("rejected_by", rule_name).cache()
    report = (
        flagged.groupBy("rejected_by").count()
        .withColumn("rejected_by", F.coalesce("rejected_by", F.lit("kept")))
        .withColumnRenamed("rejected_by", "rule")
        .withColumnRenamed("count", "rows")
    )
    kept = flagged.filter(F.col("rejected_by").isNull()).drop("rejected_by")
    return kept, report


def to_silver(kept: DataFrame) -> DataFrame:
    """Type the columns and derive the favourite of each match."""
    return kept.select(
        "season",
        "tourney_id",
        "tourney_name",
        "surface",
        "tourney_level",
        F.to_date("tourney_date", "yyyyMMdd").alias("tourney_date"),
        "round",
        F.col("best_of").cast("int").alias("best_of"),
        F.col("match_num").cast("int").alias("match_num"),
        F.col("winner_id").cast("int").alias("winner_id"),
        "winner_name",
        F.col("winner_rank").cast("int").alias("winner_rank"),
        F.col("loser_id").cast("int").alias("loser_id"),
        "loser_name",
        F.col("loser_rank").cast("int").alias("loser_rank"),
        "score",
        F.col("minutes").cast("int").alias("minutes"),
    ).withColumn(
        # Rank 1 is the best: the match is an upset when the winner had a larger rank number
        "is_upset", F.col("winner_rank") > F.col("loser_rank")
    ).withColumn(
        "rank_gap", F.abs(F.col("winner_rank") - F.col("loser_rank"))
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    started = time.perf_counter()

    bronze = read_bronze(spark)
    print(f"Bronze rows: {bronze.count()} in {bronze.select('season').distinct().count()} seasons")
    kept, report = apply_rules(bronze)
    silver = to_silver(kept)

    print("Rows removed by each cleaning rule (first rule broken):")
    report.orderBy(F.desc("rows")).show(truncate=False)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.tennis")
    silver.writeTo("polaris.tennis.silver_matches").partitionedBy("season").createOrReplace()
    report.writeTo("polaris.tennis.quality_report").createOrReplace()
    report.coalesce(1).write.mode("overwrite").option("header", True).csv(QUALITY_CSV)

    written = spark.table("polaris.tennis.silver_matches")
    print(f"Silver rows written: {written.count()}")
    written.groupBy("surface").agg(
        F.count("*").alias("matches"), F.sum(F.col("is_upset").cast("int")).alias("upsets")
    ).orderBy("surface").show()
    spark.sql("SELECT snapshot_id, committed_at, operation FROM polaris.tennis.silver_matches.snapshots").show(truncate=False)
    print(f"Spark silver job: {time.perf_counter() - started:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
