import os
import subprocess
import sys

import requests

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

FTP_BASE_URL = "https://ftp.goit.study/neoversity"
TABLES = ["athlete_bio", "athlete_event_results"]

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(SCRIPT_DIR, "data")
LANDING_DIR = os.path.join(DATA_DIR, "landing")
BRONZE_DIR = os.path.join(DATA_DIR, "bronze")


def create_spark_session():
    return (
        SparkSession.builder.appName("LandingToBronze")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def download_csv(table_name: str) -> str:
    url = f"{FTP_BASE_URL}/{table_name}.csv"
    local_path = os.path.join(LANDING_DIR, f"{table_name}.csv")

    os.makedirs(LANDING_DIR, exist_ok=True)

    print(f"  Завантажуємо {url}...")

    response = requests.get(url, stream=True)
    response.raise_for_status()

    with open(local_path, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)

    file_size = os.path.getsize(local_path)
    print(f"  Завантажено: {local_path} ({file_size:,} байт)")

    return local_path


def convert_to_parquet(spark, csv_path: str, table_name: str) -> str:
    output_path = os.path.join(BRONZE_DIR, table_name)

    print(f"  Зчитуємо CSV: {csv_path}...")

    df = spark.read.option("header", "true").option("inferSchema", "true").csv(csv_path)

    row_count = df.count()
    print(f"  Зчитано {row_count} рядків з {len(df.columns)} колонками")

    print(f"  Схема: {', '.join(df.columns)}")

    os.makedirs(BRONZE_DIR, exist_ok=True)

    print(f"  Записуємо Parquet: {output_path}...")

    (df.write.mode("overwrite").parquet(output_path))

    print(f"  Parquet збережено: {output_path}")

    return output_path


def process_table(spark, table_name: str):
    print(f"\nОбробка таблиці: {table_name}")
    print("-" * 50)

    csv_path = download_csv(table_name)

    parquet_path = convert_to_parquet(spark, csv_path, table_name)

    print(f"Таблицю '{table_name}' оброблено успішно!")
    print(f"  Landing: {csv_path}")
    print(f"  Bronze:  {parquet_path}")


def main():
    print("=" * 60)
    print("Landing to Bronze шар")
    print("=" * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        for table_name in TABLES:
            process_table(spark, table_name)

        print("\n" + "=" * 60)
        print("Landing to Bronze завершено успішно!")
        print(f"Розташування Bronze даних: {BRONZE_DIR}")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
