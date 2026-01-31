import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from configs import kafka_config
from kafka import KafkaConsumer

KAFKA_OUTPUT_TOPIC = "degreez_athlete_stats"


def create_consumer():
    return KafkaConsumer(
        KAFKA_OUTPUT_TOPIC,
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="athlete_stats_consumer_degreez",
        consumer_timeout_ms=30000,
    )


def format_value(value):
    if value is None or value == "nan" or value == "null":
        return "Без медалі"
    return value


def print_record(record):
    print("-" * 60)
    print(f"  sport:       {record.get('sport', 'N/A')}")
    print(f"  medal:       {format_value(record.get('medal'))}")
    print(f"  sex:         {record.get('sex', 'N/A')}")
    print(f"  country_noc: {record.get('country_noc', 'N/A')}")
    print(
        f"  avg_height:  {record.get('avg_height', 'N/A'):.2f}"
        if record.get("avg_height")
        else "  avg_height:  N/A"
    )
    print(
        f"  avg_weight:  {record.get('avg_weight', 'N/A'):.2f}"
        if record.get("avg_weight")
        else "  avg_weight:  N/A"
    )
    print(f"  timestamp:   {record.get('timestamp', 'N/A')}")


def main():
    print("=" * 60)
    print(f"Kafka Consumer: {KAFKA_OUTPUT_TOPIC}")
    print("=" * 60)
    print("Очікуємо повідомлення (тайм-аут 30 секунд)...")
    print()

    consumer = create_consumer()

    try:
        count = 0
        for message in consumer:
            count += 1
            record = message.value
            print(f"Запис #{count}:")
            print_record(record)
            print()

            if count >= 20:
                print("Показано перші 20 записів. Можливо є ще.")
                break

    except KeyboardInterrupt:
        print("\nЗупиняємо consumer...")
    finally:
        consumer.close()

    print("=" * 60)
    print(f"Consumer завершено. Всього отримано записів: {count}")
    print("=" * 60)


if __name__ == "__main__":
    main()
