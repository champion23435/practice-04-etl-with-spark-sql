import os
from src.spark import start_spark
from src.tasks import (
    read_register_data,
    filter_corrupted_data,
    create_timeslot_status_df,
    calculate_criticality,
    filter_by_threshold,
    read_stations_data,
    join_with_stations,
    create_station_summary,
    save_to_database,
    sort_and_save_results,
)

THRESHOLD = 0.25
REGISTER_PATH = "input/register.csv"
STATIONS_PATH = "input/stations.csv"
OUTPUT_DIR = "output"
DB_PATH = os.path.abspath(os.path.join(OUTPUT_DIR, "bike_data.db"))

if __name__ == "__main__":
    spark, logger = start_spark(
        number_cores=2,
        memory_gb=1,
        spark_config={"spark.jars.packages": "org.xerial:sqlite-jdbc:3.49.1.0"},
    )

    try:
        os.makedirs(OUTPUT_DIR, exist_ok=True)

        # Extract
        logger.warn("Зчитування даних реєстру...")
        register_df = read_register_data(spark, REGISTER_PATH)

        logger.warn("Зчитування даних станцій...")
        stations_df = read_stations_data(spark, STATIONS_PATH)

        # Transform
        logger.warn("Фільтрація пошкоджених даних...")
        clean_df = filter_corrupted_data(register_df)

        logger.warn("Формування DataFrame з часовими інтервалами...")
        timeslot_df = create_timeslot_status_df(clean_df)

        logger.warn("Обчислення критичності...")
        criticality_df = calculate_criticality(timeslot_df)

        logger.warn(f"Фільтрація за порогом критичності {THRESHOLD}...")
        critical_df = filter_by_threshold(criticality_df, THRESHOLD)

        logger.warn("Об'єднання з даними станцій...")
        joined_df = join_with_stations(critical_df, stations_df)

        logger.warn("Формування зведеного звіту по станціях...")
        summary_df = create_station_summary(critical_df)

        # Load
        logger.warn("Збереження критичних інтервалів до БД...")
        sort_and_save_results(joined_df, DB_PATH)

        logger.warn("Збереження зведеного звіту до БД...")
        save_to_database(summary_df, "station_summary", DB_PATH)

        logger.warn(f"ETL завершено. База даних: {DB_PATH}")

    except Exception as e:
        logger.error(f"Помилка виконання ETL: {str(e)}")

    spark.stop()
