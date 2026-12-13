from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def run(spark: SparkSession) -> None:

    closures = (
        spark.read
        .option("header", True)
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .csv("data/raw/rechov_sagur.csv")
    )

    businesses = (
        spark.read
        .option("multiline", True)
        .json("data/raw/businesses.json")
        .select(F.explode("features").alias("feature"))
        .select("feature.*")
    )

    closures = closures.withColumn(
        "_ingested_at", F.current_timestamp()
    )

    businesses = businesses.withColumn(
        "_ingested_at", F.current_timestamp()
    )

    closures.write.mode("overwrite").parquet(
        "data/bronze/street_closures"
    )

    businesses.write.mode("overwrite").parquet(
        "data/bronze/businesses"
    )

    print("=== BRONZE RESULTS ===")
    print("Street closures:", closures.count())
    print("Businesses:", businesses.count())
    print("Bronze completed successfully")


def main() -> None:
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("TelAviv-Bronze")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
