"""Load the raw CSVs into the MySQL ``raw`` schema.

Each table is fully replaced (TRUNCATE + INSERT) so the load is idempotent and
safe to re-run for a given batch.
"""

import csv
import sys

import mysql.connector
from mysql.connector import Error

from ingestion.config import RAW_DATA_DIR, mysql_config, mysql_connect_kwargs

TABLES = {
    "customers": ["customer_id", "first_name", "last_name", "email", "city", "state", "signup_date"],
    "products": ["product_id", "product_name", "category", "unit_price", "cost"],
    "orders": ["order_id", "customer_id", "order_date", "status", "channel"],
    "order_items": ["order_item_id", "order_id", "product_id", "quantity", "unit_price"],
}


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def load_table(cursor, table, columns, rows):
    cursor.execute(f"TRUNCATE TABLE `{table}`")
    placeholders = ", ".join(["%s"] * len(columns))
    col_list = ", ".join(f"`{c}`" for c in columns)
    sql = f"INSERT INTO `{table}` ({col_list}) VALUES ({placeholders})"
    values = [tuple((row.get(c) or None) for c in columns) for row in rows]
    cursor.executemany(sql, values)
    return len(values)


def load():
    cfg = mysql_config()
    conn = mysql.connector.connect(**mysql_connect_kwargs(cfg, cfg["raw_db"]))
    try:
        cursor = conn.cursor()
        for table, columns in TABLES.items():
            path = RAW_DATA_DIR / f"{table}.csv"
            rows = read_csv(path)
            inserted = load_table(cursor, table, columns, rows)
            conn.commit()
            print(f"[load_raw] {table}: {inserted} rows")
    finally:
        conn.close()


def main():
    try:
        load()
    except Error as exc:
        print(f"[load_raw] MySQL error: {exc}", file=sys.stderr)
        raise


if __name__ == "__main__":
    main()
