from datetime import date

from src.silver import clean_closures, clean_businesses
from test_gold import spark


def test_both_streets(spark):
    df = spark.createDataFrame(
        [
            ("1", "Street A", "Street B",
             "01/01/2023 0:00", "02/01/2023 0:00")
        ],
        ["ID", "me_shem_rechov", "ad_shem_rechov",
         "tr_from", "tr_to"],
    )

    result = clean_closures(df)

    assert result.count() == 2

    streets = {row.street_name for row in result.collect()}

    assert streets == {"Street A", "Street B"}


def test_missing_end_date(spark):
    df = spark.createDataFrame(
        [
            ("1", "Street A", "Street B",
             "01/01/2023 0:00", "")
        ],
        ["ID", "me_shem_rechov", "ad_shem_rechov",
         "tr_from", "tr_to"],
    )

    for row in clean_closures(df).collect():
        assert row.start_date == date(2023, 1, 1)
        assert row.end_date == row.start_date


def test_street_normalization(spark):
    df = spark.createDataFrame(
        [
            ("1", "  Street   A  ", "Street B",
             "01/01/2023 0:00", "02/01/2023 0:00")
        ],
        ["ID", "me_shem_rechov", "ad_shem_rechov",
         "tr_from", "tr_to"],
    )

    streets = {
        row.street_name
        for row in clean_closures(df).collect()
    }

    assert streets == {"Street A", "Street B"}


def test_latest_business_record(spark):
    schema = """
        attributes STRUCT<
            OBJECTID: BIGINT,
            id_esek: BIGINT,
            shem_rechov: STRING,
            ms_bayit: STRING,
            shimush: STRING,
            shetach: DOUBLE,
            tr_hakama: BIGINT,
            date_import: STRING
        >
    """

    df = spark.createDataFrame(
        [
            ((1, 100, "Street A", "10", "Shop",
              25.0, 1577836800000,
              "01/01/2023 10:00:00"),),

            ((2, 100, "Street A", "10", "Shop",
              50.0, 1577836800000,
              "02/01/2023 10:00:00"),),
        ],
        schema,
    )

    result = clean_businesses(df)

    assert result.count() == 1
    assert result.first().area == 50
    assert result.first().object_id == 2
