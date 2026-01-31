import json
import os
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

from configs import kafka_config, mysql_config
from kafka import KafkaProducer
from pyspark.sql import SparkSession


def create_spark_session():
    jar_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "mysql-connector-j-8.0.32.jar",
    )

    return (
        SparkSession.builder.config("spark.jars", jar_path)
        .appName("KafkaProducer")
        .master("local[*]")
        .getOrCreate()
    )


def create_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )


def read_athlete_event_results(spark):
    jdbc_url = (
        f"jdbc:mysql://{mysql_config['host']}:{mysql_config['port']}/olympic_dataset"
    )

    df = (
        spark.read.format("jdbc")
        .options(
            url=jdbc_url,
            driver="com.mysql.cj.jdbc.Driver",
            dbtable="athlete_event_results",
            user=mysql_config["user"],
            password=mysql_config["password"],
        )
        .load()
    )

    return df


def publish_to_kafka(df, topic_name):
    producer = create_kafka_producer()

    rows = df.collect()
    total_rows = len(rows)

    print(f"Публікуємо {total_rows} записів до Kafka-топіку '{topic_name}'...")

    for i, row in enumerate(rows):
        record = row.asDict()
        key = str(record.get("athlete_id", ""))

        producer.send(topic_name, key=key, value=record)

        if (i + 1) % 1000 == 0:
            print(f"  Опубліковано {i + 1}/{total_rows} записів...")

    producer.flush()
    producer.close()

    print(f"Успішно опубліковано {total_rows} записів до '{topic_name}'")


def main():
    print("=" * 60)
    print("Kafka Producer: athlete_event_results")
    print("=" * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\nЗчитуємо athlete_event_results з MySQL...")
        df = read_athlete_event_results(spark)
        print(f"Зчитано {df.count()} записів з MySQL")

        print("\nПриклад даних:")
        df.show(5, truncate=False)

        publish_to_kafka(df, "athlete_event_results")

    finally:
        spark.stop()

    print("\n" + "=" * 60)
    print("Kafka Producer завершено успішно!")
    print("=" * 60)


if __name__ == "__main__":
    main()
