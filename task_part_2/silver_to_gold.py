import os
import subprocess
import sys
from datetime import datetime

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

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp, lit

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(SCRIPT_DIR, "data")
SILVER_DIR = os.path.join(DATA_DIR, "silver")
GOLD_DIR = os.path.join(DATA_DIR, "gold")


def create_spark_session():
    return (
        SparkSession.builder.appName("SilverToGold")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def read_silver_tables(spark):
    print("Зчитуємо silver таблиці...")

    bio_path = os.path.join(SILVER_DIR, "athlete_bio")
    print(f"  Зчитуємо: {bio_path}")
    df_bio = spark.read.parquet(bio_path)
    print(f"  athlete_bio: {df_bio.count()} рядків")

    events_path = os.path.join(SILVER_DIR, "athlete_event_results")
    print(f"  Зчитуємо: {events_path}")
    df_events = spark.read.parquet(events_path)
    print(f"  athlete_event_results: {df_events.count()} рядків")

    return df_bio, df_events


def join_tables(df_bio, df_events):
    print("\nОб'єднуємо таблиці за athlete_id...")

    df_bio_selected = df_bio.select(
        col("athlete_id").alias("bio_athlete_id"),
        col("sex"),
        col("height"),
        col("weight"),
        col("country_noc").alias("bio_country_noc"),
    )

    df_joined = df_events.join(
        df_bio_selected, df_events.athlete_id == df_bio_selected.bio_athlete_id, "inner"
    )

    print(f"  Результат об'єднання: {df_joined.count()} рядків")

    return df_joined


def filter_valid_measurements(df):
    from pyspark.sql.functions import expr, length, trim

    print("\nФільтруємо валідні значення зросту/ваги...")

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

    print(f"  Валідних записів: {df_final.count()} рядків")

    return df_final


def calculate_aggregates(df):
    print("\nРозраховуємо агрегати...")

    df_with_country = df.withColumn("final_country_noc", col("country_noc"))

    df_aggregated = (
        df_with_country.groupBy("sport", "medal", "sex", "final_country_noc")
        .agg(avg("height").alias("avg_height"), avg("weight").alias("avg_weight"))
        .withColumnRenamed("final_country_noc", "country_noc")
        .withColumn("timestamp", current_timestamp())
    )

    df_aggregated = df_aggregated.select(
        "sport", "medal", "sex", "country_noc", "avg_height", "avg_weight", "timestamp"
    ).orderBy("sport", "medal", "sex", "country_noc")

    print(f"  Агрегованих записів: {df_aggregated.count()} рядків")

    return df_aggregated


def save_to_gold(df):
    gold_path = os.path.join(GOLD_DIR, "avg_stats")

    print(f"\nЗберігаємо в gold шар: {gold_path}")

    os.makedirs(GOLD_DIR, exist_ok=True)

    (df.write.mode("overwrite").parquet(gold_path))

    print("  Gold дані збережено успішно!")


def show_sample_results(spark):
    gold_path = os.path.join(GOLD_DIR, "avg_stats")

    print("\n" + "=" * 80)
    print("Приклад результатів Gold шару:")
    print("=" * 80)

    df = spark.read.parquet(gold_path)
    df.show(20, truncate=False)

    print(f"\nВсього записів у gold шарі: {df.count()}")


def main():
    print("=" * 60)
    print("Silver to Gold шар")
    print("=" * 60)

    if not os.path.exists(SILVER_DIR):
        print(f"Помилка: Silver директорія не знайдена: {SILVER_DIR}")
        print("Спочатку запустіть bronze_to_silver.py.")
        sys.exit(1)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df_bio, df_events = read_silver_tables(spark)

        df_joined = join_tables(df_bio, df_events)

        df_filtered = filter_valid_measurements(df_joined)

        df_aggregated = calculate_aggregates(df_filtered)

        save_to_gold(df_aggregated)

        show_sample_results(spark)

        print("\n" + "=" * 60)
        print("Silver to Gold завершено успішно!")
        print(f"Розташування Gold даних: {os.path.join(GOLD_DIR, 'avg_stats')}")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
