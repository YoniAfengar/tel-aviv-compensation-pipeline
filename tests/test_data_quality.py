import pytest
from pyspark.sql import functions as F

from test_gold import spark


@pytest.mark.parametrize("suffix", ["", "_adjusted"])
def test_real_data_quality(spark, suffix):
    daily = spark.read.parquet(
        f"data/gold/daily_compensation{suffix}"
    )

    businesses = spark.read.parquet(
        f"data/gold/business_compensation{suffix}"
    )

    streets = spark.read.parquet(
        f"data/gold/street_compensation{suffix}"
    )

    silver = spark.read.parquet(
        "data/silver/businesses"
    )

    assert daily.count() > 0

    assert silver.count() == (
        silver.select("business_id").distinct().count()
    )

    assert daily.count() == (
        daily.select(
            "business_id", "closure_date"
        ).distinct().count()
    )

    assert daily.filter(
        F.col("daily_compensation").isNull()
        | (F.col("daily_compensation") <= 0)
        | (F.col("daily_compensation") > 10000)
    ).count() == 0

    assert daily.filter(
        F.col("daily_compensation")
        != F.least(F.col("area") * 100, F.lit(10000))
    ).count() == 0

    assert daily.filter(
        F.year("closure_date") != 2023
    ).count() == 0

    if suffix == "_adjusted":
        assert daily.filter(
            F.col("established_at").isNull()
            | (
                F.to_date("established_at")
                > F.col("closure_date")
            )
        ).count() == 0

    daily_total = daily.agg(
        F.sum("daily_compensation")
    ).first()[0]

    business_total = businesses.agg(
        F.sum("total_compensation")
    ).first()[0]

    street_total = streets.agg(
        F.sum("total_compensation")
    ).first()[0]

    assert daily_total == business_total == street_total


def test_model_consistency(spark):
    baseline = spark.read.parquet(
        "data/gold/daily_compensation"
    )

    adjusted = spark.read.parquet(
        "data/gold/daily_compensation_adjusted"
    )

    columns = [
        "business_id",
        "closure_date",
        "daily_compensation",
    ]

    unmatched = adjusted.select(*columns).join(
        baseline.select(*columns),
        columns,
        "left_anti",
    )

    assert unmatched.count() == 0

    assert adjusted.count() <= baseline.count()

    baseline_total = baseline.agg(
        F.sum("daily_compensation")
    ).first()[0]

    adjusted_total = adjusted.agg(
        F.sum("daily_compensation")
    ).first()[0]

    assert adjusted_total <= baseline_total
