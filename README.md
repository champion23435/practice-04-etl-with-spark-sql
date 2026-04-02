[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/kf0Ogxw5)
# ETL за допомогою Spark SQL: StudentBike

## Огляд завдання

Ви розробник у компанії **StudentBike**, яка займається орендою велосипедів. Компанія має мережу станцій, де зберігаються велосипеди. Якщо на станції немає вільних місць для велосипедів протягом певного часового інтервалу (`timeslot`), це означає, що попит у цей час і місці є дуже високим. Щоб покращити обслуговування клієнтів, потрібно знати, куди і коли доставляти більше велосипедів.

Ваше завдання - реалізувати **ETL-процес** (Extract, Transform, Load), який:

1. **Extract** - зчитує IoT-дані з CSV-файлів
2. **Transform** - очищає дані, обчислює "критичність" кожної пари `(станція, часовий інтервал)` та формує зведений звіт по станціях
3. **Load** - зберігає результати до бази даних SQLite через JDBC

> [!TIP]
> Реалізацію функцій можна виконати з використанням чистого `DataFrame` API, `Pandas on Spark` API або чистих `SQL` запитів. Вибір за вами.

## Встановлення Java 17 (Eclipse Temurin)

Для роботи Apache Spark необхідно встановити Java. Рекомендується використовувати Java 17 (Eclipse Temurin).

### Для Windows

1. Завантажте інсталятор Java 17 (Eclipse Temurin) з [офіційного сайту](https://adoptium.net/temurin/releases/?version=17).
2. Виберіть інсталятор `.msi` для вашої системи (x64 для 64-розрядних систем).
3. Запустіть інсталятор і дотримуйтесь інструкцій на екрані.
4. Після встановлення перевірте, чи правильно встановлено Java:

   ```powershell
   java -version
   ```

   Ви повинні побачити щось на зразок:

   ```
   openjdk version "17.x.x" 20xx-xx-xx
   OpenJDK Runtime Environment Temurin-17.x.x+x (build 17.x.x+x)
   OpenJDK 64-Bit Server VM Temurin-17.x.x+x (build 17.x.x+x, mixed mode, sharing)
   ```

### Для Linux

1. Додайте репозиторій Adoptium:
   ```bash
   # Для Debian/Ubuntu
   wget -O - https://packages.adoptium.net/artifactory/api/gpg/key/public | sudo apt-key add -
   echo "deb https://packages.adoptium.net/artifactory/deb $(awk -F= '/^VERSION_CODENAME/{print$2}' /etc/os-release) main" | sudo tee /etc/apt/sources.list.d/adoptium.list
   sudo apt update
   
   # Для Fedora/RHEL/CentOS
   sudo dnf install -y https://packages.adoptium.net/artifactory/rpm/centos/$(rpm --eval %{centos_ver})/x86_64/Packages/adoptium-release-$(rpm --eval %{centos_ver})-1.noarch.rpm
   ```

2. Встановіть Java 17:
   ```bash
   # Для Debian/Ubuntu
   sudo apt install temurin-17-jdk
   
   # Для Fedora/RHEL/CentOS
   sudo dnf install temurin-17-jdk
   ```

3. Перевірте встановлення:
   ```bash
   java -version
   ```

### Для macOS

1. Використовуйте Homebrew для встановлення:
   ```bash
   brew tap homebrew/cask-versions
   brew install --cask temurin@17
   ```

2. Або завантажте інсталятор `.pkg` з [офіційного сайту](https://adoptium.net/temurin/releases/?version=17).

3. Перевірте встановлення:
   ```bash
   java -version
   ```

4. Якщо у вас виникли проблеми з шляхами Java, виконайте:
   ```bash
   echo 'export PATH="/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home/bin:$PATH"' >> ~/.bashrc
   source ~/.bashrc
   ```

## Налаштування середовища розробки

Перед виконанням завдання потрібно налаштувати середовище розробки.

### Створення віртуального середовища Python

1. Для Windows:
    ```powershell
    python -m venv venv
    ```

2. Для Linux/macOS:
    ```bash
    python3 -m venv venv
    ```

### Активація віртуального середовища

1. Для Windows:
    ```powershell
    .\venv\Scripts\activate
    ```

2. Для Linux/macOS:
    ```bash
    source venv/bin/activate
    ```

> [!NOTE]
> Після активації віртуального середовища ви побачите префікс `(venv)` перед командним рядком.

### Встановлення необхідних пакетів з файлу `requirements.txt`

```bash
pip install -r requirements.txt
```

## Набір даних

### 1. Файл `input/register.csv`

Містить інформацію з IoT-системи моніторингу про кількість використаних і вільних слотів на станціях оренди велосипедів. Кожен рядок відповідає одному запису про ситуацію на одній станції в певний момент часу.

Формат рядка (поля розділені символом табуляції `\t`):
```
stationId\ttimestamp\tusedslots\tfreeslots
```

де `timestamp` має формат `datetime`.

> [!NOTE]
> Перший рядок файлу містить заголовок.

> [!IMPORTANT]
> Деякі дані в наборі даних пошкоджено через тимчасові збої мережі та/або системи моніторингу. Це означає, що деякі рядки характеризуються `used_slots = 0` і `free_slots = 0` одночасно. **Ці рядки необхідно відфільтрувати** перед виконанням будь-яких операцій.

### 2. Файл `input/stations.csv`

Містить опис станцій.

Формат рядка (поля розділені символом табуляції `\t`):
```
stationId\tlongitude\tlatitude\tname
```

> [!NOTE]
> Перший рядок файлу містить заголовок.

## Опис задачі

Кожна пара "день тижня – година" є "часовим інтервалом" (`timeslot`) і пов'язана з усіма показаннями моніторингу для цієї пари, незалежно від дати. Наприклад, часовий інтервал `Wednesday - 17` відповідає всім показанням, зробленим у середу з `17:00:00` до `17:59:59`.

Станція $S_i$ знаходиться в критичному стані, якщо кількість вільних слотів дорівнює `0` (всі велосипеди на станції заброньовані).

*Критичність* станції $S_i$ у часовому інтервалі $T_j$ визначається як:

```math
\frac{\text{кількість записів із числом вільних слотів = 0 для пари}_{\left(S_i,T_j\right)}}{\text{загальна кількість записів для пари}_{\left(S_i,T_j\right)}}
```

## Покроковий план виконання завдання

Завдання знаходяться у файлі `src/tasks.py`.

> [!IMPORTANT]
> Перевірте файл `main.py`, щоб зрозуміти, як використовуються всі функції. Це допоможе вам з правильною реалізацією.

### Крок 1. Зчитування даних реєстру

Прочитайте вміст вхідного файлу `register.csv` і збережіть його у DataFrame.

Вхідний файл має заголовок. Роздільником є символ табуляції `\t`.

Схема даних:
- `station`: integer (nullable = true)
- `timestamp`: timestamp (nullable = true)
- `used_slots`: integer (nullable = true)
- `free_slots`: integer (nullable = true)

### Крок 2. Фільтрація пошкоджених даних

Видаліть рядки, де одночасно `free_slots = 0` та `used_slots = 0`.

### Крок 3. Визначення статусу заповненості

Нам потрібен логічний маркер, щоб побачити, заповнена станція чи ні. Це реалізовано через UDF під назвою `full_function(free_slots: int)`, яка повертає:
- `1`, якщо `free_slots` дорівнює `0`
- `0`, якщо `free_slots` більше `0`

> Якщо ви використовуєте Pandas on Spark API, застосуйте цю логіку безпосередньо без UDF.

### Крок 4. Формування DataFrame з часовими інтервалами

Створіть DataFrame з такою схемою:
- `station`: integer (nullable = true)
- `dayofweek`: string (nullable = true)
- `hour`: integer (nullable = true)
- `fullstatus`: integer (nullable = true) - 1 = заповнена, 0 = є вільні місця

### Крок 5. Обчислення критичності

Визначте одну групу для кожної комбінації `(station, dayofweek, hour)` та обчисліть "критичність" як середнє значення `fullstatus`.

Результуючий DataFrame повинен мати колонки: `station`, `dayofweek`, `hour`, `criticality`.

### Крок 6. Фільтрація за порогом

Виберіть лише рядки з `criticality > threshold`.

> [!NOTE]
> `threshold` є параметром конфігурації. Візьміть значення від `0.1` до `0.5`. Значення за замовчуванням - `0.25`.

### Крок 7. Зчитування даних станцій

Прочитайте вміст вхідного файлу `stations.csv` і збережіть його у DataFrame.

Вхідний файл має заголовок. Роздільником є символ табуляції `\t`.

Схема даних:
- `id`: integer (nullable = true)
- `longitude`: double (nullable = true)
- `latitude`: double (nullable = true)
- `name`: string (nullable = true)

### Крок 8. Об'єднання з таблицею станцій

Об'єднайте (`JOIN`) відфільтровані критичні часові інтервали з таблицею станцій, щоб отримати географічні координати станцій.

### Крок 9. Сортування та збереження критичних інтервалів до БД

Відсортуйте вміст DataFrame та збережіть результат до таблиці `critical_stations` у базі даних `output/bike_data.db`.

Порядок сортування:
1. Критичність (за спаданням)
2. ID станції (за зростанням)
3. День тижня (за зростанням)
4. Година (за зростанням)

Збережіть лише такі атрибути:
- `station` - ідентифікатор станції
- `dayofweek` - день тижня
- `hour` - година
- `criticality` - значення критичності
- `longitude` - довгота станції
- `latitude` - широта станції

### Крок 10. Формування зведеного звіту по станціях

Обчисліть зведену статистику для кожної станції на основі відфільтрованих критичних інтервалів (до об'єднання зі станціями).

Результуючий DataFrame повинен мати такі поля:
- `station` - ідентифікатор станції
- `avg_criticality` - середня критичність по всіх критичних часових інтервалах станції
- `max_criticality` - максимальна критичність серед усіх часових інтервалів станції
- `critical_timeslot_count` - кількість критичних часових інтервалів для станції

Збережіть цей звіт до таблиці `station_summary` у тій самій базі даних `output/bike_data.db`.

## Структура проєкту

```
├── input/
│   ├── register.csv              # IoT-дані про заповненість слотів
│   └── stations.csv              # Метадані станцій (координати, назви)
├── output/
│   └── bike_data.db              # Вихідна база даних SQLite
│       ├── critical_stations     # Таблиця критичних часових інтервалів
│       └── station_summary       # Зведений звіт по станціях
├── src/
│   ├── tasks.py                  # Модуль з функціями ETL процесу
│   ├── spark.py                  # Модуль для ініціалізації Spark сесії
│   └── logger.py                 # Модуль для логування
├── main.py                       # Головний скрипт запуску ETL процесу
├── requirements.txt              # Залежності проєкту
└── README.md                     # Документація проєкту
```

Основні функції в `src/tasks.py`:

- `full_function()` - UDF для визначення статусу заповненості станції
- `read_register_data()` - зчитування IoT-даних з CSV
- `filter_corrupted_data()` - фільтрація пошкоджених рядків
- `create_timeslot_status_df()` - формування DataFrame з часовими інтервалами
- `calculate_criticality()` - обчислення критичності по групах
- `filter_by_threshold()` - фільтрація за порогом критичності
- `read_stations_data()` - зчитування метаданих станцій
- `join_with_stations()` - об'єднання з даними станцій
- `create_station_summary()` - формування зведеного звіту по станціях *(нова функція)*
- `save_to_database()` - збереження DataFrame до SQLite через JDBC *(нова функція)*
- `sort_and_save_results()` - сортування і збереження критичних інтервалів до БД

## Запис даних до SQLite через JDBC

У цьому завданні результати зберігаються не у файл CSV, а до реляційної бази даних SQLite. Для цього використовується JDBC-драйвер разом із можливостями Spark для запису DataFrame.

### Підключення JDBC-драйвера

При ініціалізації SparkSession вкажіть SQLite JDBC як залежність:

```python
spark, _ = start_spark(
    number_cores=2,
    memory_gb=1,
    spark_config={"spark.jars.packages": "org.xerial:sqlite-jdbc:3.49.1.0"}
)
```

### Запис DataFrame до SQLite

```python
import os

db_path = os.path.abspath("output/bike_data.db")
jdbc_url = f"jdbc:sqlite:{db_path}"

df.write \
    .format("jdbc") \
    .option("url", jdbc_url) \
    .option("dbtable", "critical_stations") \
    .option("driver", "org.sqlite.JDBC") \
    .mode("overwrite") \
    .save()
```

### Читання таблиці з SQLite назад у Spark

```python
result_df = spark.read \
    .format("jdbc") \
    .option("url", jdbc_url) \
    .option("dbtable", "critical_stations") \
    .option("driver", "org.sqlite.JDBC") \
    .load()
```

> [!NOTE]
> SQLite не підтримує паралельний запис, тому Spark автоматично використовує один розділ при записі через JDBC до SQLite. Для великих наборів даних у реальних проєктах використовуйте PostgreSQL або інші СУБД з підтримкою паралельного доступу.

## Поради щодо Spark SQL

### Зчитування CSV з роздільником табуляції

```python
df = spark.read \
    .option("header", "true") \
    .option("delimiter", "\t") \
    .option("inferSchema", "true") \
    .csv(input_path)
```

### Вилучення дня тижня та години з timestamp

```python
from pyspark.sql.functions import date_format, hour

df = df.withColumn("dayofweek", date_format("timestamp", "EE")) \
       .withColumn("hour", hour("timestamp"))
```

### Реєстрація та використання UDF

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import IntegerType

full_udf = udf(full_function, IntegerType())
df = df.withColumn("fullstatus", full_udf(df["free_slots"]))
```

або через реєстрацію в SparkSession:

```python
spark.udf.register("full", full_function, IntegerType())
df = df.selectExpr("station", "date_format(timestamp, 'EE') as dayofweek",
                   "hour(timestamp) as hour", "full(free_slots) as fullstatus")
```

### Агрегація для обчислення критичності

```python
from pyspark.sql.functions import avg

criticality_df = df.groupBy("station", "dayofweek", "hour") \
                   .agg(avg("fullstatus").alias("criticality"))
```

## Критерії оцінювання (20 балів)

### Основні вимоги (14 балів)

1. **Зчитування та обробка даних (4 бали)**:
   - Правильне зчитування вхідних файлів з роздільником `\t` - 2 бали
   - Правильне фільтрування пошкоджених даних та реалізація UDF `full_function` - 2 бали

2. **Обчислення критичності (4 бали)**:
   - Правильне формування DataFrame з часовими інтервалами (`station`, `dayofweek`, `hour`, `fullstatus`) - 2 бали
   - Правильне обчислення критичності та фільтрація за порогом - 2 бали

3. **Об'єднання та збереження критичних інтервалів до БД (4 бали)**:
   - Правильне об'єднання з таблицею станцій та сортування - 2 бали
   - Коректний запис до таблиці `critical_stations` у SQLite через JDBC - 2 бали

4. **Якість коду та документація (2 бали)**:
   - Чистий, організований код з доречними коментарями - 1 бал
   - Логічна структура та дотримання вимог до сигнатур функцій - 1 бал

### Додаткові вимоги (6 балів)

1. **Зведений звіт по станціях (4 бали)**:
   - Правильне обчислення агрегованих показників (`avg_criticality`, `max_criticality`, `critical_timeslot_count`) - 2 бали
   - Коректний запис до таблиці `station_summary` у SQLite через JDBC - 2 бали

2. **Обробка помилок та валідація даних (2 бали)**:
   - Перевірка існування вхідних файлів та коректності параметрів - 1 бал
   - Логування ключових кроків ETL-процесу - 1 бал

## Важливі зауваження

1. **Запис до SQLite через JDBC**: SQLite - це файлова СУБД. Перед записом переконайтесь, що директорія `output/` існує. Spark не створює директорії автоматично при запису через JDBC.

2. **Режим запису**: Використовуйте `mode("overwrite")` при записі, щоб замінити таблицю у випадку повторного запуску ETL.

3. **Зовнішні ключі**: SQLite не має вбудованого механізму перевірки зовнішніх ключів. Переконайтесь у коректності даних на рівні трансформацій Spark.

4. **Паралелізм**: При зчитуванні з SQLite через JDBC кількість партицій за замовчуванням дорівнює 1. Це нормально для даного завдання.
