from datetime import date, datetime, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.gold import (
    build_closure_days,
    calculate_daily_compensation,
    aggregate_businesses,
    aggregate_streets,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("CompensationTests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def make_business(spark, area, established=None):
    return spark.createDataFrame(
        [
            (
                1,
                "Test Street",
                "Restaurant",
                float(area),
                established or datetime(2020, 1, 1, tzinfo=timezone.utc),
            )
        ],
        [
            "business_id",
            "street_name",
            "business_type",
            "area",
            "established_at",
        ],
    )


def make_days(spark):
    return spark.createDataFrame(
        [
            ("Test Street", date(2023, 1, 1)),
            ("Test Street", date(2023, 1, 2)),
        ],
        ["street_name", "closure_date"],
    )


def test_standard_compensation(spark):
    daily = calculate_daily_compensation(
        make_business(spark, 25),
        make_days(spark),
    )

    total = daily.agg(F.sum("daily_compensation")).first()[0]

    assert total == 5000


def test_daily_cap(spark):
    daily = calculate_daily_compensation(
        make_business(spark, 200),
        make_days(spark),
    )

    assert daily.agg(F.max("daily_compensation")).first()[0] == 10000
    assert daily.agg(F.sum("daily_compensation")).first()[0] == 20000


def test_overlapping_closures(spark):
    closures = spark.createDataFrame(
        [
            ("Test Street", date(2023, 1, 1), date(2023, 1, 2)),
            ("Test Street", date(2023, 1, 2), date(2023, 1, 3)),
        ],
        ["street_name", "start_date", "end_date"],
    )

    assert build_closure_days(closures).count() == 3


def test_only_2023(spark):
    closures = spark.createDataFrame(
        [
            ("Test Street", date(2022, 12, 30), date(2023, 1, 2)),
            ("Test Street", date(2023, 12, 31), date(2024, 1, 2)),
        ],
        ["street_name", "start_date", "end_date"],
    )

    days = build_closure_days(closures)

    assert days.count() == 3

    assert days.filter(
        F.year("closure_date") != 2023
    ).count() == 0


def test_business_not_yet_established(spark):
    daily = calculate_daily_compensation(
        make_business(spark, 25, datetime(2023, 1, 2, tzinfo=timezone.utc)),
        make_days(spark),
        require_established=True,
    )

    assert daily.count() == 1


def test_cost_per_area(spark):
    daily = calculate_daily_compensation(
        make_business(spark, 25),
        make_days(spark),
    )

    result = aggregate_businesses(daily).first()

    assert result.total_compensation == 5000
    assert result.cost_per_area == 200
    assert result.affected_days == 2


def test_aggregation_consistency(spark):
    daily = calculate_daily_compensation(
        make_business(spark, 25),
        make_days(spark),
    )

    businesses = aggregate_businesses(daily)
    streets = aggregate_streets(businesses)

    business_total = businesses.agg(
        F.sum("total_compensation")
    ).first()[0]

    street_total = streets.agg(
        F.sum("total_compensation")
    ).first()[0]

    assert business_total == street_total == 5000


def test_baseline_model_without_establishment_filter(spark):
    daily = calculate_daily_compensation(
        make_business(
            spark, 25,
            datetime(2023, 1, 2, tzinfo=timezone.utc),
        ),
        make_days(spark),
    )

    assert daily.count() == 2
    assert daily.agg(F.sum("daily_compensation")).first()[0] == 5000
