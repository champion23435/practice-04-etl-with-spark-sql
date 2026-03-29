"""
Цей модуль містить функції ETL-процесу для аналізу критичності велосипедних станцій.

ETL-процес:
  Extract  — зчитування IoT-даних з CSV-файлів
  Transform — очищення, обчислення критичності, формування зведеного звіту
  Load     — збереження результатів до бази даних SQLite через JDBC
"""

from pyspark.sql import SparkSession, DataFrame


def full_function(free_slots: int) -> int:
    """
    Визначає, чи станція знаходиться в заповненому стані.

    Args:
        free_slots: Кількість вільних слотів на станції

    Returns:
        1, якщо станція заповнена (free_slots = 0), 0 в іншому випадку
    """
    if free_slots == 0:
        return 1
    else:
        return 0


def read_register_data(spark: SparkSession, input_path: str) -> DataFrame:
    """
    Зчитує файл register.csv у DataFrame.

    Формат файлу: поля розділені символом табуляції.
    Схема: station (int), timestamp (timestamp), used_slots (int), free_slots (int).

    Args:
        spark: SparkSession
        input_path: Шлях до файлу register.csv

    Returns:
        DataFrame з даними реєстру
    """
    # TODO: Реалізувати зчитування CSV з роздільником '\t' та inferSchema=True
    pass


def filter_corrupted_data(df: DataFrame) -> DataFrame:
    """
    Відфільтровує пошкоджені рядки, де одночасно free_slots = 0 та used_slots = 0.

    Args:
        df: DataFrame з даними реєстру

    Returns:
        DataFrame з видаленими пошкодженими рядками
    """
    # TODO: Реалізувати фільтрацію рядків де NOT (used_slots = 0 AND free_slots = 0)
    pass


def create_timeslot_status_df(df: DataFrame) -> DataFrame:
    """
    Створює DataFrame з полями: station, dayofweek, hour та fullstatus.

    Застосовує UDF full_function для обчислення статусу заповненості.
    День тижня визначається з timestamp у форматі 'EE' (наприклад: 'Mon', 'Tue').
    Година визначається з timestamp.

    Args:
        df: DataFrame з очищеними даними реєстру

    Returns:
        DataFrame зі схемою:
            station (int), dayofweek (str), hour (int), fullstatus (int)
    """
    # TODO: Реалізувати вилучення dayofweek та hour з timestamp, застосувати full_function
    pass


def calculate_criticality(df: DataFrame) -> DataFrame:
    """
    Обчислює критичність для кожної групи (station, dayofweek, hour).

    Критичність визначається як середнє значення fullstatus у межах групи.

    Args:
        df: DataFrame з полями station, dayofweek, hour, fullstatus

    Returns:
        DataFrame зі схемою:
            station (int), dayofweek (str), hour (int), criticality (double)
    """
    # TODO: Реалізувати groupBy + agg(avg("fullstatus").alias("criticality"))
    pass


def filter_by_threshold(df: DataFrame, threshold: float = 0.25) -> DataFrame:
    """
    Відфільтровує рядки, де критичність перевищує вказаний поріг.

    Args:
        df: DataFrame з полем criticality
        threshold: Мінімальний поріг критичності (за замовчуванням: 0.25)

    Returns:
        DataFrame лише з рядками, де criticality > threshold
    """
    # TODO: Реалізувати фільтрацію criticality > threshold
    pass


def read_stations_data(spark: SparkSession, input_path: str) -> DataFrame:
    """
    Зчитує файл stations.csv у DataFrame.

    Формат файлу: поля розділені символом табуляції.
    Схема: id (int), longitude (double), latitude (double), name (str).

    Args:
        spark: SparkSession
        input_path: Шлях до файлу stations.csv

    Returns:
        DataFrame з даними станцій
    """
    # TODO: Реалізувати зчитування CSV з роздільником '\t' та inferSchema=True
    pass


def join_with_stations(critical_df: DataFrame, stations_df: DataFrame) -> DataFrame:
    """
    Об'єднує критичні часові інтервали з таблицею станцій для отримання координат.

    Args:
        critical_df: DataFrame з критичними інтервалами (містить поле station)
        stations_df: DataFrame з даними станцій (містить поля id, longitude, latitude)

    Returns:
        DataFrame з доданими полями longitude та latitude
    """
    # TODO: Реалізувати JOIN між critical_df (station) та stations_df (id)
    pass


def create_station_summary(critical_df: DataFrame) -> DataFrame:
    """
    Формує зведений звіт по станціях на основі відфільтрованих критичних інтервалів.

    Обчислює агреговані показники для кожної станції:
    - середню критичність по всіх критичних часових інтервалах
    - максимальну критичність серед усіх часових інтервалів
    - кількість критичних часових інтервалів

    Args:
        critical_df: DataFrame з відфільтрованими критичними інтервалами
                     (містить поля station, criticality)

    Returns:
        DataFrame зі схемою:
            station (int),
            avg_criticality (double),
            max_criticality (double),
            critical_timeslot_count (long)
    """
    # TODO: Реалізувати groupBy("station").agg(avg, max, count) для поля criticality
    pass


def save_to_database(
    df: DataFrame,
    table_name: str,
    db_path: str,
    mode: str = "overwrite"
) -> None:
    """
    Зберігає DataFrame до таблиці SQLite через JDBC.

    Args:
        df: DataFrame для збереження
        table_name: Назва таблиці у базі даних
        db_path: Абсолютний шлях до файлу SQLite (наприклад: /path/to/output/bike_data.db)
        mode: Режим запису — 'overwrite' (замінити) або 'append' (додати).
              За замовчуванням: 'overwrite'
    """
    # TODO: Реалізувати запис через df.write.format("jdbc")
    #   .option("url", f"jdbc:sqlite:{db_path}")
    #   .option("dbtable", table_name)
    #   .option("driver", "org.sqlite.JDBC")
    #   .mode(mode)
    #   .save()
    pass


def sort_and_save_results(df: DataFrame, db_path: str) -> None:
    """
    Сортує результати та зберігає їх до таблиці critical_stations у SQLite.

    Порядок сортування:
    1. criticality (за спаданням)
    2. station (за зростанням)
    3. dayofweek (за зростанням)
    4. hour (за зростанням)

    Зберігає лише поля: station, dayofweek, hour, criticality, longitude, latitude.

    Args:
        df: DataFrame з об'єднаними даними критичних інтервалів та станцій
        db_path: Абсолютний шлях до файлу SQLite
    """
    # TODO: Реалізувати сортування та виклик save_to_database(sorted_df, "critical_stations", db_path)
    pass
