import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

if "JAVA_HOME" not in os.environ:
    try:
        java_home = (
            subprocess.check_output(
                ["/opt/homebrew/bin/brew", "--prefix", "openjdk@17"], text=True
            ).strip()
            + "/libexec/openjdk.jdk/Contents/Home"
        )
        os.environ["JAVA_HOME"] = java_home
    except Exception:
        pass

os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0 pyspark-shell"
)

from configs import kafka_config, mysql_config
from kafka import KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp, expr, struct, to_json
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

JDBC_URL = f"jdbc:mysql://{mysql_config['host']}:{mysql_config['port']}"
JDBC_USER = mysql_config["user"]
JDBC_PASSWORD = mysql_config["password"]

KAFKA_BOOTSTRAP_SERVERS = kafka_config["bootstrap_servers"][0]
KAFKA_INPUT_TOPIC = "athlete_event_results"
KAFKA_OUTPUT_TOPIC = "degreez_athlete_stats"

OUTPUT_DATABASE = "degreez"
OUTPUT_TABLE = "athlete_enriched_agg"

BATCH_SIZE = 50000

JAR_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "mysql-connector-j-8.0.32.jar",
)


athlete_event_schema = StructType(
    [
        StructField("athlete_id", IntegerType(), True),
        StructField("sport", StringType(), True),
        StructField("medal", StringType(), True),
        StructField("country_noc", StringType(), True),
        StructField("edition", StringType(), True),
        StructField("edition_id", IntegerType(), True),
        StructField("event", StringType(), True),
        StructField("result_id", IntegerType(), True),
        StructField("isTeamSport", StringType(), True),
    ]
)


def create_spark_session():
    return (
        SparkSession.builder.appName("AthleteStreamingPipeline")
        .master("local[*]")
        .config("spark.jars", JAR_PATH)
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def get_kafka_write_options():
    return {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "kafka.security.protocol": kafka_config["security_protocol"],
        "kafka.sasl.mechanism": kafka_config["sasl_mechanism"],
        "kafka.sasl.jaas.config": (
            f"org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{kafka_config["username"]}" '
            f'password="{kafka_config["password"]}";'
        ),
        "topic": KAFKA_OUTPUT_TOPIC,
    }


# Етап 1: Зчитування біо-даних атлетів з MySQL


def read_athlete_bio(spark):
    print("Етап 1: Зчитуємо біо-дані атлетів з MySQL...")

    df = (
        spark.read.format("jdbc")
        .options(
            url=f"{JDBC_URL}/olympic_dataset",
            driver="com.mysql.cj.jdbc.Driver",
            dbtable="athlete_bio",
            user=JDBC_USER,
            password=JDBC_PASSWORD,
        )
        .load()
    )

    print(f"  Зчитано {df.count()} записів біо-даних атлетів")
    return df


# Етап 2: Фільтрація невалідних значень зросту/ваги


def filter_valid_bio(df):
    print("Етап 2: Фільтруємо невалідні значення зросту/ваги...")

    # Використовуємо try_cast для безпечної конвертації
    df_with_numeric = df.withColumn(
        "height_num", expr("try_cast(height as double)")
    ).withColumn("weight_num", expr("try_cast(weight as double)"))

    df_filtered = df_with_numeric.filter(
        (col("height_num").isNotNull()) & (col("weight_num").isNotNull())
    )

    df_final = (
        df_filtered.withColumn("height", col("height_num"))
        .withColumn("weight", col("weight_num"))
        .drop("height_num", "weight_num")
    )

    print(f"  Відфільтровано до {df_final.count()} валідних записів")
    return df_final


# Етап 3: Зчитування результатів змагань з Kafka (порціями)


def read_kafka_batch(batch_size, group_id_suffix=""):
    print(f"Етап 3: Зчитуємо до {batch_size} записів з Kafka...")

    consumer = KafkaConsumer(
        KAFKA_INPUT_TOPIC,
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id=f"streaming_pipeline_degreez_{group_id_suffix}",
        consumer_timeout_ms=30000,  # 30 секунд тайм-аут
    )

    records = []
    for message in consumer:
        records.append(message.value)
        if len(records) >= batch_size:
            break
        if len(records) % 10000 == 0:
            print(f"    Зчитано {len(records)} записів...")

    consumer.close()
    print(f"  Зчитано {len(records)} записів з Kafka")
    return records


# Етап 4: Об'єднання даних з біо-даними


def join_with_bio(df_events, df_bio):
    print("Етап 4: Об'єднуємо з біо-даними...")

    df_bio_selected = df_bio.select(
        col("athlete_id").cast("int").alias("bio_athlete_id"),
        "sex",
        "height",
        "weight",
    )

    df_joined = df_events.join(
        df_bio_selected, df_events.athlete_id == df_bio_selected.bio_athlete_id, "inner"
    )

    print(f"  Результат об'єднання: {df_joined.count()} записів")
    return df_joined


# Етап 5: Розрахунок агрегованої статистики


def calculate_aggregates(df_joined):
    print("Етап 5: Розраховуємо агрегати...")

    df_aggregated = (
        df_joined.groupBy("sport", "medal", "sex", "country_noc")
        .agg(avg("height").alias("avg_height"), avg("weight").alias("avg_weight"))
        .withColumn("timestamp", current_timestamp())
    )

    print(f"  Агрегованих записів: {df_aggregated.count()}")
    return df_aggregated


# Етап 6: Запис результатів


def write_to_kafka(df_aggregated):
    print(f"Етап 6.a): Записуємо до Kafka-топіку '{KAFKA_OUTPUT_TOPIC}'...")

    kafka_df = df_aggregated.select(
        to_json(
            struct(
                "sport",
                "medal",
                "sex",
                "country_noc",
                "avg_height",
                "avg_weight",
                "timestamp",
            )
        ).alias("value")
    )

    kafka_write_options = get_kafka_write_options()
    kafka_df.write.format("kafka").options(**kafka_write_options).save()

    print("  Запис до Kafka завершено")


def write_to_mysql(df_aggregated):
    print(
        f"Етап 6.b): Записуємо до MySQL таблиці '{OUTPUT_DATABASE}.{OUTPUT_TABLE}'..."
    )

    (
        df_aggregated.write.format("jdbc")
        .option("url", f"{JDBC_URL}/{OUTPUT_DATABASE}")
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", OUTPUT_TABLE)
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .mode("append")
        .save()
    )

    print("  Запис до MySQL завершено")


def process_batch(spark, df_bio_filtered, batch_num):
    print(f"\n{'=' * 60}")
    print(f"Батч {batch_num}")
    print("=" * 60)

    # Етап 3: Читаємо порцію з Kafka
    kafka_records = read_kafka_batch(
        BATCH_SIZE, f"batch_{batch_num}_{int(time.time())}"
    )

    if not kafka_records:
        print("  Немає нових даних в Kafka")
        return False, 0

    df_events = spark.createDataFrame(kafka_records, athlete_event_schema)

    # Етап 4: JOIN з біо-даними
    df_joined = join_with_bio(df_events, df_bio_filtered)

    if df_joined.count() == 0:
        print("  JOIN не дав результатів")
        return True, 0

    # Етап 5: Агрегація
    df_aggregated = calculate_aggregates(df_joined)

    # Етап 6: Запис результатів
    write_to_kafka(df_aggregated)
    write_to_mysql(df_aggregated)

    agg_count = df_aggregated.count()
    print(f"\nБатч {batch_num} завершено: {agg_count} агрегованих записів")

    return True, agg_count


def main():
    print("=" * 70)
    print("Потоковий пайплайн обробки даних атлетів")
    print("=" * 70)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Етап 1: Зчитуємо біо-дані атлетів з MySQL
        df_bio = read_athlete_bio(spark)

        # Етап 2: Фільтруємо невалідні зріст/вагу
        df_bio_filtered = filter_valid_bio(df_bio)

        df_bio_filtered.cache()

        print("\nПриклад біо-даних після фільтрації:")
        df_bio_filtered.show(5, truncate=False)

        print("\n" + "=" * 70)
        print("Починаємо потокову обробку (порціями по", BATCH_SIZE, "записів)")
        print("Натисніть Ctrl+C для зупинки")
        print("=" * 70)

        batch_num = 0
        total_aggregated = 0

        while True:
            batch_num += 1
            has_data, agg_count = process_batch(spark, df_bio_filtered, batch_num)
            total_aggregated += agg_count

            if not has_data:
                print("\nДані закінчились. Очікуємо нові дані...")
                print(
                    "(Запустіть kafka_producer.py в іншому терміналі для додавання даних)"
                )
                print("Натисніть Ctrl+C для завершення.")

                time.sleep(10)
                continue

    except KeyboardInterrupt:
        print("\n\nЗупиняємо пайплайн...")
    finally:
        spark.stop()

    print("\n" + "=" * 70)
    print(f"Пайплайн завершено.")
    print(f"Всього оброблено батчів: {batch_num}")
    print(f"Всього агрегованих записів: {total_aggregated}")
    print("=" * 70)


if __name__ == "__main__":
    main()
