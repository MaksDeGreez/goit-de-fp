import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import mysql.connector
from configs import mysql_config

DATABASE_NAME = "degreez"
TABLE_NAME = "athlete_enriched_agg"


def get_connection():
    return mysql.connector.connect(
        host=mysql_config["host"],
        port=mysql_config["port"],
        user=mysql_config["user"],
        password=mysql_config["password"],
        database=DATABASE_NAME,
    )


def check_output():
    print("=" * 80)
    print(f"Перевірка MySQL: {DATABASE_NAME}.{TABLE_NAME}")
    print("=" * 80)

    try:
        conn = get_connection()
        cursor = conn.cursor()

        cursor.execute(f"SELECT COUNT(*) FROM {TABLE_NAME};")
        count = cursor.fetchone()[0]
        print(f"\nВсього записів: {count}")

        print("\nПриклад даних (останні 20 записів):")
        print("-" * 80)

        cursor.execute(f"""
            SELECT sport, medal, sex, country_noc, avg_height, avg_weight, timestamp
            FROM {TABLE_NAME}
            ORDER BY id DESC
            LIMIT 20;
        """)

        rows = cursor.fetchall()

        print(
            f"{'sport':<25} {'medal':<10} {'sex':<6} {'country':<8} {'avg_height':<12} {'avg_weight':<12} {'timestamp'}"
        )
        print("-" * 80)

        for row in rows:
            sport, medal, sex, country, height, weight, ts = row
            height_str = f"{height:.2f}" if height else "N/A"
            weight_str = f"{weight:.2f}" if weight else "N/A"
            print(
                f"{sport or 'N/A':<25} {medal or 'N/A':<10} {sex or 'N/A':<6} {country or 'N/A':<8} {height_str:<12} {weight_str:<12} {ts}"
            )

        cursor.close()
        conn.close()

        print("-" * 80)

    except mysql.connector.Error as e:
        print(f"Помилка: {e}")
        sys.exit(1)


def main():
    check_output()
    print("\nПеревірку завершено!")


if __name__ == "__main__":
    main()
