from pyspark.sql import SparkSession
from pyspark.sql import functions as F


YEAR = 2023
DAILY_RATE = 100
DAILY_CAP = 10000


def build_closure_days(closures):
    year_start = F.lit(f"{YEAR}-01-01").cast("date")
    year_end = F.lit(f"{YEAR}-12-31").cast("date")

    return (
        closures
        .filter(
            (F.col("start_date") <= year_end)
            & (F.col("end_date") >= year_start)
        )
        .withColumn(
            "start_date",
            F.greatest("start_date", year_start)
        )
        .withColumn(
            "end_date",
            F.least("end_date", year_end)
        )
        .select(
            "street_name",
            F.explode(
                F.sequence("start_date", "end_date")
            ).alias("closure_date"),
        )
        .dropDuplicates(["street_name", "closure_date"])
    )


def calculate_daily_compensation(
    businesses,
    closure_days,
    require_established=False,
):
    daily = businesses.join(
        closure_days, "street_name", "inner"
    )

    if require_established:
        daily = daily.filter(
            F.to_date("established_at")
            <= F.col("closure_date")
        )

    return (
        daily
        .withColumn(
            "uncapped_compensation",
            F.col("area") * DAILY_RATE
        )
        .withColumn(
            "daily_compensation",
            F.least(
                F.col("uncapped_compensation"),
                F.lit(DAILY_CAP)
            )
        )
        .withColumn(
            "cap_applied",
            F.col("uncapped_compensation") > DAILY_CAP
        )
        .withColumn("year", F.lit(YEAR))
    )


def aggregate_businesses(daily):
    return (
        daily
        .groupBy(
            "year",
            "business_id",
            "street_name",
            "business_type",
            "area",
        )
        .agg(
            F.countDistinct("closure_date").alias("affected_days"),
            F.sum("daily_compensation").alias("total_compensation"),
            F.avg("daily_compensation").alias("avg_daily_compensation"),
            F.sum(
                F.col("cap_applied").cast("int")
            ).alias("capped_days"),
        )
        .withColumn(
            "cost_per_area",
            F.round(
                F.col("total_compensation") / F.col("area"),
                2
            )
        )
    )


def aggregate_streets(business_totals):
    return (
        business_totals
        .groupBy("year", "street_name")
        .agg(
            F.countDistinct("business_id").alias("affected_businesses"),
            F.sum("area").alias("total_area"),
            F.sum("affected_days").alias("total_business_days"),
            F.sum("total_compensation").alias("total_compensation"),
            F.avg("total_compensation").alias("avg_compensation_per_business"),
            F.sum("capped_days").alias("total_capped_days"),
        )
        .withColumn(
            "cost_per_area",
            F.round(
                F.col("total_compensation") / F.col("total_area"),
                2
            )
        )
    )


def run_model(
    businesses,
    closure_days,
    model_name,
    suffix,
    require_established,
):
    daily = calculate_daily_compensation(
        businesses,
        closure_days,
        require_established=require_established,
    ).cache()

    try:
        business_totals = aggregate_businesses(daily)
        street_totals = aggregate_streets(business_totals)

        datasets = {
            f"daily_compensation{suffix}": daily,
            f"business_compensation{suffix}": business_totals,
            f"street_compensation{suffix}": street_totals,
        }

        print(f"\n=== {model_name.upper()} ===")

        for name, df in datasets.items():
            df.write.mode("overwrite").parquet(
                f"data/gold/{name}"
            )

            print(f"{name}: {df.count()}")

        daily.agg(
            F.countDistinct("business_id").alias("affected_businesses"),
            F.countDistinct("street_name").alias("affected_streets"),
            F.count("*").alias("compensated_business_days"),
            F.sum("daily_compensation").alias("total_compensation"),
            F.max("daily_compensation").alias("max_daily_compensation"),
        ).show(truncate=False)

    finally:
        daily.unpersist()


def run(spark: SparkSession) -> None:
    closures = spark.read.parquet(
        "data/silver/street_closures"
    )

    businesses = spark.read.parquet(
        "data/silver/businesses"
    )

    closure_days = build_closure_days(closures)

    closure_days.write.mode("overwrite").parquet(
        "data/gold/closure_days"
    )

    print("Unique closure days:", closure_days.count())

    run_model(
        businesses,
        closure_days,
        model_name="Baseline Model",
        suffix="",
        require_established=False,
    )

    run_model(
        businesses,
        closure_days,
        model_name="Historical Eligibility Model",
        suffix="_adjusted",
        require_established=True,
    )

    print("Gold completed successfully")


def main() -> None:
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("TelAviv-Gold")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
