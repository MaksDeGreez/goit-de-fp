import os
import re
import subprocess
import sys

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
from pyspark.sql.functions import col, lower, regexp_replace, trim
from pyspark.sql.types import StringType

TABLES = ["athlete_bio", "athlete_event_results"]

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(SCRIPT_DIR, "data")
BRONZE_DIR = os.path.join(DATA_DIR, "bronze")
SILVER_DIR = os.path.join(DATA_DIR, "silver")


def create_spark_session():
    return (
        SparkSession.builder.appName("BronzeToSilver")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def clean_text_column(df, column_name: str):
    return df.withColumn(
        column_name,
        trim(
            regexp_replace(
                regexp_replace(col(column_name), r"[^\x20-\x7E]", ""), r"\s+", " "
            )
        ),
    )


def clean_text_columns(df):
    string_columns = [
        field.name
        for field in df.schema.fields
        if isinstance(field.dataType, StringType)
    ]

    print(
        f"  Очищуємо {len(string_columns)} текстових колонок: {', '.join(string_columns)}"
    )

    for col_name in string_columns:
        df = clean_text_column(df, col_name)

    return df


def deduplicate_rows(df):
    initial_count = df.count()
    df_deduped = df.dropDuplicates()
    final_count = df_deduped.count()

    removed = initial_count - final_count
    print(f"  Видалено {removed} дублікатів ({initial_count} -> {final_count})")

    return df_deduped


def process_table(spark, table_name: str):
    print(f"\nОбробка таблиці: {table_name}")
    print("-" * 50)

    bronze_path = os.path.join(BRONZE_DIR, table_name)
    silver_path = os.path.join(SILVER_DIR, table_name)

    print(f"  Зчитуємо з: {bronze_path}")
    df = spark.read.parquet(bronze_path)
    initial_count = df.count()
    print(f"  Зчитано {initial_count} рядків з {len(df.columns)} колонками")

    print("  Очищуємо текстові колонки...")
    df_cleaned = clean_text_columns(df)

    print("  Видаляємо дублікати...")
    df_deduped = deduplicate_rows(df_cleaned)

    os.makedirs(SILVER_DIR, exist_ok=True)

    print(f"  Записуємо в: {silver_path}")
    (df_deduped.write.mode("overwrite").parquet(silver_path))

    print(f"Таблицю '{table_name}' оброблено успішно!")
    print(f"  Bronze: {bronze_path}")
    print(f"  Silver: {silver_path}")


def main():
    print("=" * 60)
    print("Bronze to Silver шар")
    print("=" * 60)

    if not os.path.exists(BRONZE_DIR):
        print(f"Помилка: Bronze директорія не знайдена: {BRONZE_DIR}")
        print("Спочатку запустіть landing_to_bronze.py.")
        sys.exit(1)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        for table_name in TABLES:
            process_table(spark, table_name)

        print("\n" + "=" * 60)
        print("Bronze to Silver завершено успішно!")
        print(f"Розташування Silver даних: {SILVER_DIR}")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
