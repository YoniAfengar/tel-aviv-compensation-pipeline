from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def normalize_street(column):
    return F.trim(F.regexp_replace(column, r"\s+", " "))


def clean_closures(df):
    start = F.to_date(
        F.try_to_timestamp("tr_from", F.lit("dd/MM/yyyy H:mm"))
    )

    end = F.to_date(
        F.try_to_timestamp("tr_to", F.lit("dd/MM/yyyy H:mm"))
    )

    return (
        df.select(
            F.col("ID").cast("long").alias("closure_id"),
            F.explode(
                F.array("me_shem_rechov", "ad_shem_rechov")
            ).alias("street_name"),
            start.alias("start_date"),
            F.when(
                F.col("tr_to").isNull() |
                (F.trim("tr_to") == ""),
                start
            ).otherwise(end).alias("end_date"),
        )
        .withColumn(
            "street_name",
            normalize_street(F.col("street_name"))
        )
    )


def clean_businesses(df):
    businesses = df.select(
        F.col("attributes.OBJECTID").cast("long").alias("object_id"),
        F.col("attributes.id_esek").cast("long").alias("business_id"),
        normalize_street(
            F.col("attributes.shem_rechov")
        ).alias("street_name"),
        F.col("attributes.ms_bayit").alias("house_number"),
        F.col("attributes.shimush").alias("business_type"),
        F.col("attributes.shetach").cast("decimal(18,2)").alias("area"),
        F.timestamp_millis(
            F.col("attributes.tr_hakama").cast("long")
        ).alias("established_at"),
        F.try_to_timestamp(
            F.col("attributes.date_import"),
            F.lit("dd/MM/yyyy HH:mm:ss")
        ).alias("imported_at"),
    )

    window = Window.partitionBy("business_id").orderBy(
        F.col("imported_at").desc_nulls_last(),
        F.col("object_id").desc(),
    )

    return (
        businesses
        .filter(F.col("business_id").isNotNull())
        .withColumn("row_number", F.row_number().over(window))
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )


def run(spark: SparkSession) -> None:
    raw_closures = spark.read.parquet(
        "data/bronze/street_closures"
    )

    raw_businesses = spark.read.parquet(
        "data/bronze/businesses"
    )

    closures = clean_closures(raw_closures)

    valid_closure = F.coalesce(
        F.col("street_name").isNotNull()
        & (F.col("street_name") != "")
        & F.col("start_date").isNotNull()
        & F.col("end_date").isNotNull()
        & (F.col("end_date") >= F.col("start_date")),
        F.lit(False),
    )

    closure_rejects = closures.filter(~valid_closure)

    closures = (
        closures.filter(valid_closure)
        .dropDuplicates()
    )

    businesses = clean_businesses(raw_businesses)

    valid_business = F.coalesce(
        F.col("street_name").isNotNull()
        & (F.col("street_name") != "")
        & F.col("area").isNotNull()
        & (F.col("area") > 0),
        F.lit(False),
    )

    business_rejects = businesses.filter(~valid_business)
    businesses = businesses.filter(valid_business)

    datasets = {
        "street_closures": closures,
        "businesses": businesses,
        "closure_rejects": closure_rejects,
        "business_rejects": business_rejects,
    }

    print("=== SILVER RESULTS ===")

    for name, df in datasets.items():
        df.write.mode("overwrite").parquet(
            f"data/silver/{name}"
        )
        print(f"{name}: {df.count()}")

    print("=== BUSINESS ESTABLISHMENT YEARS ===")

    (
        businesses
        .groupBy(F.year("established_at").alias("year"))
        .count()
        .orderBy("year")
        .show(100, truncate=False)
    )

    print("Silver completed successfully")


def main() -> None:
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("TelAviv-Silver")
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
