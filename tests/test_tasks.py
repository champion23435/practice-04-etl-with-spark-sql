import os
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, TimestampType, StringType, DoubleType,
)
from datetime import datetime

from src.spark import start_spark
from src.tasks import (
    full_function,
    filter_corrupted_data,
    create_timeslot_status_df,
    calculate_criticality,
    filter_by_threshold,
    join_with_stations,
    create_station_summary,
    save_to_database,
    sort_and_save_results,
)


@pytest.fixture(scope="session")
def spark():
    """Creates a SparkSession for testing with SQLite JDBC support."""
    spark, _ = start_spark(
        number_cores=1,
        memory_gb=1,
        spark_config={"spark.jars.packages": "org.xerial:sqlite-jdbc:3.49.1.0"},
    )
    spark.udf.register("full", full_function)
    yield spark
    spark.stop()


@pytest.fixture
def register_data(spark):
    """Sample register data including normal and corrupted rows."""
    schema = StructType([
        StructField("station", IntegerType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("used_slots", IntegerType(), True),
        StructField("free_slots", IntegerType(), True),
    ])

    data = [
        # Station 1 — Sunday 12:00 (2 normal + 1 full)
        (1, datetime(2023, 1, 1, 12, 0, 0), 3, 2),
        (1, datetime(2023, 1, 1, 12, 30, 0), 5, 0),   # full
        (1, datetime(2023, 1, 1, 13, 0, 0), 3, 2),
        # Station 2 — Monday 14:00 (2 full out of 3)
        (2, datetime(2023, 1, 2, 14, 0, 0), 2, 3),
        (2, datetime(2023, 1, 2, 14, 30, 0), 5, 0),   # full
        (2, datetime(2023, 1, 2, 14, 59, 0), 5, 0),   # full
        # Corrupted row — station 3 (both slots are 0)
        (3, datetime(2023, 1, 3, 16, 0, 0), 0, 0),
    ]

    return spark.createDataFrame(data, schema)


@pytest.fixture
def stations_data(spark):
    """Sample stations metadata."""
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("name", StringType(), True),
    ])

    data = [
        (1, 30.5, 50.5, "Station 1"),
        (2, 31.0, 51.0, "Station 2"),
        (3, 31.5, 51.5, "Station 3"),
    ]

    return spark.createDataFrame(data, schema)


# ---------------------------------------------------------------------------
# Core logic tests (carried over from the previous assignment)
# ---------------------------------------------------------------------------

def test_full_function():
    """full_function should return 1 when free_slots is 0, 0 otherwise."""
    assert full_function(0) == 1, "Should return 1 when free_slots is 0"
    assert full_function(1) == 0, "Should return 0 when free_slots is greater than 0"
    assert full_function(5) == 0, "Should return 0 when free_slots is greater than 0"


def test_filter_corrupted_data(spark, register_data):
    """Corrupted rows (used_slots=0 and free_slots=0 simultaneously) must be removed."""
    filtered_df = filter_corrupted_data(register_data)

    assert filtered_df.count() == 6, "Should filter out exactly one corrupted row"

    corrupted_count = filtered_df.filter("used_slots = 0 AND free_slots = 0").count()
    assert corrupted_count == 0, "No rows with both used_slots=0 and free_slots=0 should remain"


def test_create_timeslot_status_df(spark, register_data):
    """Timeslot status DataFrame must have the correct schema and row count."""
    filtered_df = filter_corrupted_data(register_data)
    timeslot_df = create_timeslot_status_df(filtered_df)

    assert "station" in timeslot_df.columns, "Should contain station column"
    assert "dayofweek" in timeslot_df.columns, "Should contain dayofweek column"
    assert "hour" in timeslot_df.columns, "Should contain hour column"
    assert "fullstatus" in timeslot_df.columns, "Should contain fullstatus column"

    assert timeslot_df.count() == 6, "Row count should match the filtered input"

    fullstatus_values = {row["fullstatus"] for row in timeslot_df.collect()}
    assert fullstatus_values.issubset({0, 1}), "fullstatus must only contain 0 or 1"


def test_calculate_criticality(spark, register_data):
    """Criticality must be computed as the mean of fullstatus per (station, dayofweek, hour)."""
    filtered_df = filter_corrupted_data(register_data)
    timeslot_df = create_timeslot_status_df(filtered_df)
    criticality_df = calculate_criticality(timeslot_df)

    assert "station" in criticality_df.columns, "Should contain station column"
    assert "dayofweek" in criticality_df.columns, "Should contain dayofweek column"
    assert "hour" in criticality_df.columns, "Should contain hour column"
    assert "criticality" in criticality_df.columns, "Should contain criticality column"

    station2_rows = criticality_df.filter("station = 2").collect()
    assert len(station2_rows) > 0, "Should have at least one row for station 2"

    # Station 2 has 2 full slots out of 3 → criticality ≈ 0.667
    for row in station2_rows:
        assert abs(row["criticality"] - 0.667) < 0.1, (
            "Criticality for station 2 should be approximately 0.667 (2 full out of 3)"
        )


def test_filter_by_threshold(spark, register_data):
    """Only rows with criticality strictly above the threshold must be kept."""
    filtered_df = filter_corrupted_data(register_data)
    timeslot_df = create_timeslot_status_df(filtered_df)
    criticality_df = calculate_criticality(timeslot_df)

    threshold = 0.5
    critical_df = filter_by_threshold(criticality_df, threshold)

    for row in critical_df.collect():
        assert row["criticality"] > threshold, (
            f"All criticality values should be greater than {threshold}"
        )


def test_join_with_stations(spark, register_data, stations_data):
    """Joining critical intervals with stations must add longitude and latitude columns."""
    filtered_df = filter_corrupted_data(register_data)
    timeslot_df = create_timeslot_status_df(filtered_df)
    criticality_df = calculate_criticality(timeslot_df)
    critical_df = filter_by_threshold(criticality_df, 0.25)

    joined_df = join_with_stations(critical_df, stations_data)

    assert "longitude" in joined_df.columns, "Should contain longitude column from stations"
    assert "latitude" in joined_df.columns, "Should contain latitude column from stations"

    for row in joined_df.collect():
        assert row["station"] == row["id"], "Station ID should match after JOIN"


# ---------------------------------------------------------------------------
# New ETL function tests
# ---------------------------------------------------------------------------

def test_create_station_summary(spark, register_data):
    """Station summary must aggregate avg, max criticality and timeslot count per station."""
    filtered_df = filter_corrupted_data(register_data)
    timeslot_df = create_timeslot_status_df(filtered_df)
    criticality_df = calculate_criticality(timeslot_df)
    critical_df = filter_by_threshold(criticality_df, 0.25)

    summary_df = create_station_summary(critical_df)

    assert "station" in summary_df.columns, "Should contain station column"
    assert "avg_criticality" in summary_df.columns, "Should contain avg_criticality column"
    assert "max_criticality" in summary_df.columns, "Should contain max_criticality column"
    assert "critical_timeslot_count" in summary_df.columns, "Should contain critical_timeslot_count column"

    assert summary_df.count() > 0, "Summary should not be empty"

    for row in summary_df.collect():
        assert row["avg_criticality"] > 0.25, "avg_criticality should be above the threshold"
        assert row["max_criticality"] >= row["avg_criticality"], (
            "max_criticality must be >= avg_criticality"
        )
        assert row["critical_timeslot_count"] >= 1, (
            "critical_timeslot_count must be at least 1"
        )


def test_save_to_database(spark, register_data, tmp_path):
    """DataFrame saved to SQLite must be readable back with the same row count and columns."""
    db_path = str((tmp_path / "test.db").resolve())
    table_name = "test_table"

    save_to_database(register_data, table_name, db_path)

    jdbc_url = f"jdbc:sqlite:{db_path}"
    loaded_df = (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table_name)
        .option("driver", "org.sqlite.JDBC")
        .load()
    )

    assert loaded_df.count() == register_data.count(), (
        "Row count after save and reload must match"
    )
    for col in register_data.columns:
        assert col in loaded_df.columns, f"Column '{col}' missing after reload from DB"


def test_save_to_database_overwrite(spark, register_data, tmp_path):
    """Writing twice in overwrite mode must not duplicate rows."""
    db_path = str((tmp_path / "overwrite_test.db").resolve())
    table_name = "overwrite_table"

    save_to_database(register_data, table_name, db_path)
    save_to_database(register_data, table_name, db_path, mode="overwrite")

    jdbc_url = f"jdbc:sqlite:{db_path}"
    loaded_df = (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table_name)
        .option("driver", "org.sqlite.JDBC")
        .load()
    )

    assert loaded_df.count() == register_data.count(), (
        "After overwrite the table must contain exactly as many rows as the input DataFrame"
    )


def test_sort_and_save_results(spark, register_data, stations_data, tmp_path):
    """Results must be sorted correctly and saved to the critical_stations table in SQLite."""
    filtered_df = filter_corrupted_data(register_data)
    timeslot_df = create_timeslot_status_df(filtered_df)
    criticality_df = calculate_criticality(timeslot_df)
    critical_df = filter_by_threshold(criticality_df, 0.25)
    joined_df = join_with_stations(critical_df, stations_data)

    db_path = str((tmp_path / "bike_data.db").resolve())
    sort_and_save_results(joined_df, db_path)

    jdbc_url = f"jdbc:sqlite:{db_path}"
    result_df = (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "critical_stations")
        .option("driver", "org.sqlite.JDBC")
        .load()
    )

    assert result_df.count() > 0, "critical_stations table must not be empty"

    required_columns = {"station", "dayofweek", "hour", "criticality", "longitude", "latitude"}
    assert required_columns.issubset(set(result_df.columns)), (
        f"Missing required columns: {required_columns - set(result_df.columns)}"
    )

    pandas_df = result_df.toPandas()

    if len(pandas_df) > 1:
        for i in range(len(pandas_df) - 1):
            curr_crit = pandas_df.iloc[i]["criticality"]
            next_crit = pandas_df.iloc[i + 1]["criticality"]

            if curr_crit == next_crit:
                curr_station = pandas_df.iloc[i]["station"]
                next_station = pandas_df.iloc[i + 1]["station"]

                if curr_station == next_station:
                    if pandas_df.iloc[i]["dayofweek"] == pandas_df.iloc[i + 1]["dayofweek"]:
                        assert pandas_df.iloc[i]["hour"] <= pandas_df.iloc[i + 1]["hour"], (
                            "Hours should be sorted in ascending order"
                        )
                else:
                    assert curr_station <= next_station, (
                        "Station IDs should be sorted in ascending order"
                    )
            else:
                assert curr_crit >= next_crit, (
                    "Criticality should be sorted in descending order"
                )
