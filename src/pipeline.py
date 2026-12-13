import argparse
from time import perf_counter

from pyspark.sql import SparkSession

from src import ingestion, bronze, silver, gold, export


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Tel Aviv Compensation Pipeline"
    )

    parser.add_argument(
        "--skip-ingestion",
        action="store_true",
        help="Reuse existing raw data",
    )

    args = parser.parse_args()
    started = perf_counter()

    if not args.skip_ingestion:
        print("\n=== INGESTION ===")
        ingestion.main()

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("TelAviv-Pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        for name, stage in [
            ("Bronze", bronze.run),
            ("Silver", silver.run),
            ("Gold", gold.run),
            ("Export", export.run),
        ]:
            print(f"\n=== RUNNING {name.upper()} ===")

            stage_started = perf_counter()
            stage(spark)

            elapsed = perf_counter() - stage_started
            print(f"{name} duration: {elapsed:.2f}s")

    finally:
        spark.stop()

    elapsed = perf_counter() - started

    print("\n=== PIPELINE SUCCESS ===")
    print(f"Total duration: {elapsed:.2f}s")


if __name__ == "__main__":
    main()
