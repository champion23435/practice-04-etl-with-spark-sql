"""
Цей модуль містить функції ETL-процесу для аналізу критичності велосипедних станцій.

ETL-процес:
  Extract  — зчитування IoT-даних з CSV-файлів
  Transform — очищення, обчислення критичності, формування зведеного звіту
  Load     — збереження результатів до бази даних SQLite через JDBC
"""

import os
import sqlite3
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, udf, hour, date_format, avg, max as spark_max, count
from pyspark.sql.types import IntegerType


def full_function(free_slots: int) -> int:
    """Визначає, чи станція знаходиться в заповненому стані."""
    if free_slots == 0:
        return 1
    else:
        return 0

# Реєструємо функцію як UDF
full_udf = udf(full_function, IntegerType())


def read_register_data(spark: SparkSession, input_path: str) -> DataFrame:
    """Зчитує файл register.csv у DataFrame."""
    return spark.read.csv(input_path, header=True, sep="\t", inferSchema=True)


def filter_corrupted_data(df: DataFrame) -> DataFrame:
    """Відфільтровує пошкоджені рядки."""
    return df.filter(~((col("free_slots") == 0) & (col("used_slots") == 0)))


def create_timeslot_status_df(df: DataFrame) -> DataFrame:
    """Створює DataFrame з часовими інтервалами та статусом."""
    return df.select(
        col("station"),
        date_format(col("timestamp"), "EE").alias("dayofweek"),
        hour(col("timestamp")).alias("hour"),
        full_udf(col("free_slots")).alias("fullstatus")
    )


def calculate_criticality(df: DataFrame) -> DataFrame:
    """Обчислює критичність для кожної групи."""
    return df.groupBy("station", "dayofweek", "hour") \
             .agg(avg("fullstatus").alias("criticality"))


def filter_by_threshold(df: DataFrame, threshold: float = 0.25) -> DataFrame:
    """Відфільтровує рядки за порогом."""
    return df.filter(col("criticality") > threshold)


def read_stations_data(spark: SparkSession, input_path: str) -> DataFrame:
    """Зчитує файл stations.csv."""
    return spark.read.csv(input_path, header=True, sep="\t", inferSchema=True)


def join_with_stations(critical_df: DataFrame, stations_df: DataFrame) -> DataFrame:
    """Об'єднує критичні часові інтервали з координатами."""
    return critical_df.join(stations_df, critical_df.station == stations_df.id, "inner")


def create_station_summary(critical_df: DataFrame) -> DataFrame:
    """Формує зведений звіт по станціях."""
    return critical_df.groupBy("station").agg(
        avg("criticality").alias("avg_criticality"),
        spark_max("criticality").alias("max_criticality"),
        count("*").alias("critical_timeslot_count")
    )


def save_to_database(
    df: DataFrame,
    table_name: str,
    db_path: str,
    mode: str = "overwrite"
) -> None:
    """Зберігає DataFrame до таблиці SQLite через JDBC."""
    
    # 1. Отримуємо абсолютний шлях та створюємо папку
    abs_db_path = os.path.abspath(db_path)
    os.makedirs(os.path.dirname(abs_db_path), exist_ok=True)
    
    # 2. WORKAROUND: Створюємо таблицю-заглушку, щоб уникнути багу Spark + SQLite
    try:
        conn = sqlite3.connect(abs_db_path)
        conn.execute(f"CREATE TABLE IF NOT EXISTS {table_name} (dummy TEXT)")
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"Попередження при створенні заглушки: {e}")

    # 3. Записуємо дані через Spark
    jdbc_url = f"jdbc:sqlite:{abs_db_path}"
    df.write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", table_name) \
        .option("driver", "org.sqlite.JDBC") \
        .mode(mode) \
        .save()


def sort_and_save_results(df: DataFrame, db_path: str) -> None:
    """Сортує результати та зберігає їх у SQLite."""
    final_df = df.select(
        "station", "dayofweek", "hour", "criticality", "longitude", "latitude"
    )

    sorted_df = final_df.orderBy(
        col("criticality").desc(),
        col("station").asc(),
        col("dayofweek").asc(),
        col("hour").asc()
    )

    save_to_database(sorted_df, "critical_stations", db_path)