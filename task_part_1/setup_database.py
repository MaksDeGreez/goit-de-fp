import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import mysql.connector
from configs import mysql_config
from mysql.connector import Error

DATABASE_NAME = "degreez"
TABLE_NAME = "athlete_enriched_agg"


def get_connection(database=None):
    config = {
        "host": mysql_config["host"],
        "port": mysql_config["port"],
        "user": mysql_config["user"],
        "password": mysql_config["password"],
    }
    if database:
        config["database"] = database
    return mysql.connector.connect(**config)


def create_database():
    print(f"Створюємо базу даних '{DATABASE_NAME}'...")

    conn = get_connection()
    cursor = conn.cursor()

    cursor.execute(f"CREATE DATABASE IF NOT EXISTS {DATABASE_NAME};")
    conn.commit()

    cursor.close()
    conn.close()

    print(f"  База даних '{DATABASE_NAME}' готова")


def create_table():
    print(f"Створюємо таблицю '{TABLE_NAME}'...")

    conn = get_connection(DATABASE_NAME)
    cursor = conn.cursor()

    cursor.execute(f"DROP TABLE IF EXISTS {TABLE_NAME};")

    cursor.execute(f"""
        CREATE TABLE {TABLE_NAME} (
            id INT AUTO_INCREMENT PRIMARY KEY,
            sport VARCHAR(100),
            medal VARCHAR(50),
            sex VARCHAR(10),
            country_noc VARCHAR(10),
            avg_height DOUBLE,
            avg_weight DOUBLE,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)
    conn.commit()

    cursor.close()
    conn.close()

    print(f"  Таблицю '{TABLE_NAME}' створено")


def show_table_structure():
    print(f"\nСтруктура таблиці {DATABASE_NAME}.{TABLE_NAME}:")

    conn = get_connection(DATABASE_NAME)
    cursor = conn.cursor()

    cursor.execute(f"DESCRIBE {TABLE_NAME};")
    rows = cursor.fetchall()

    print("-" * 60)
    for row in rows:
        print(f"  {row[0]:20} {row[1]:20} {row[2]}")
    print("-" * 60)

    cursor.close()
    conn.close()


def main():
    print("=" * 60)
    print("Налаштування бази даних для потокового пайплайну")
    print("=" * 60)

    try:
        create_database()
        create_table()
        show_table_structure()

        print("\n" + "=" * 60)
        print("Налаштування бази даних завершено успішно!")
        print("=" * 60)

    except Error as e:
        print(f"Помилка: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
