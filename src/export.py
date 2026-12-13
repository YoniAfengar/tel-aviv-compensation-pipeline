from pathlib import Path
from pyspark.sql import SparkSession


DATASETS = {
    "silver/street_closures": "clean_street_closures",
    "silver/businesses": "clean_businesses",
    "silver/closure_rejects": "closure_rejects",
    "silver/business_rejects": "business_rejects",
    "gold/business_compensation": "business_compensation_2023",
    "gold/street_compensation": "street_compensation_2023",
    "gold/business_compensation_adjusted": "business_compensation_adjusted_2023",
    "gold/street_compensation_adjusted": "street_compensation_adjusted_2023",
}


def run(spark: SparkSession) -> None:
    output_dir = Path("outputs")
    output_dir.mkdir(exist_ok=True)

    for source, name in DATASETS.items():
        df = spark.read.parquet(f"data/{source}")

        temp_dir = output_dir / f"_tmp_{name}"

        (
            df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .option("encoding", "UTF-8")
            .csv(str(temp_dir))
        )

        csv_file = next(temp_dir.glob("part-*.csv"))
        csv_file.replace(output_dir / f"{name}.csv")

        for file in temp_dir.iterdir():
            file.unlink()

        temp_dir.rmdir()

        print(f"{name}.csv: {df.count()} rows")

    print("Export completed successfully")


def main() -> None:
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("TelAviv-Export")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
