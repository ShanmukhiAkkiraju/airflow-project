"""PySpark job: read ``raw`` tables from MySQL, clean/validate, write ``clean``.

Runs in local mode by default (``SPARK_MASTER=local[*]``), so it can run inside
the Airflow container or on a developer machine without a cluster. The JDBC
driver jar is picked up from ``MYSQL_JDBC_JAR``.
"""

import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion.config import jdbc_url, mysql_config

VALID_STATUSES = ["completed", "pending", "cancelled", "returned"]
JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"


def build_spark(app_name="retail-clean"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    jars = os.getenv("MYSQL_JDBC_JAR")
    if jars and os.path.exists(jars):
        builder = builder.config("spark.jars", jars).config("spark.driver.extraClassPath", jars)
    return builder.getOrCreate()


def read_jdbc(spark, url, table):
    cfg = mysql_config()
    return (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", table)
        .option("user", cfg["user"])
        .option("password", cfg["password"])
        .option("driver", JDBC_DRIVER)
        .load()
    )


def write_jdbc(df, url, table):
    cfg = mysql_config()
    (
        df.write.format("jdbc")
        .option("url", url)
        .option("dbtable", table)
        .option("user", cfg["user"])
        .option("password", cfg["password"])
        .option("driver", JDBC_DRIVER)
        .option("truncate", "true")
        .mode("overwrite")
        .save()
    )


# ---------------------------------------------------------------------------
# Pure transforms (no I/O) so they are easy to unit test.
# ---------------------------------------------------------------------------
def clean_customers(df: DataFrame) -> DataFrame:
    return (
        df.select(
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.initcap(F.trim(F.col("first_name"))).alias("first_name"),
            F.initcap(F.trim(F.col("last_name"))).alias("last_name"),
            F.lower(F.trim(F.col("email"))).alias("email"),
            F.initcap(F.trim(F.col("city"))).alias("city"),
            F.upper(F.trim(F.col("state"))).alias("state"),
            F.to_date(F.trim(F.col("signup_date"))).alias("signup_date"),
        )
        .filter(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
        .dropDuplicates(["customer_id"])
    )


def clean_products(df: DataFrame) -> DataFrame:
    return (
        df.select(
            F.trim(F.col("product_id")).alias("product_id"),
            F.trim(F.col("product_name")).alias("product_name"),
            F.initcap(F.trim(F.col("category"))).alias("category"),
            F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
            F.col("cost").cast("decimal(12,2)").alias("cost"),
        )
        .filter(
            F.col("product_id").isNotNull()
            & F.col("unit_price").isNotNull()
            & (F.col("unit_price") > 0)
        )
        .dropDuplicates(["product_id"])
    )


def clean_orders(df: DataFrame) -> DataFrame:
    return (
        df.select(
            F.trim(F.col("order_id")).alias("order_id"),
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.to_date(F.trim(F.col("order_date"))).alias("order_date"),
            F.lower(F.trim(F.col("status"))).alias("status"),
            F.lower(F.trim(F.col("channel"))).alias("channel"),
        )
        .filter(F.col("order_id").isNotNull() & F.col("status").isin(VALID_STATUSES))
        .dropDuplicates(["order_id"])
    )


def clean_order_items(df: DataFrame, products: DataFrame) -> DataFrame:
    items = df.select(
        F.trim(F.col("order_item_id")).alias("order_item_id"),
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("product_id")).alias("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
    ).filter(F.col("order_item_id").isNotNull() & (F.col("quantity") > 0))

    price_lookup = products.select(
        F.col("product_id").alias("p_product_id"),
        F.col("unit_price").alias("product_price"),
    )
    items = (
        items.join(price_lookup, items["product_id"] == price_lookup["p_product_id"], "left")
        .withColumn("unit_price", F.coalesce(F.col("unit_price"), F.col("product_price")))
        .withColumn("line_total", (F.col("quantity") * F.col("unit_price")).cast("decimal(14,2)"))
        .drop("p_product_id", "product_price")
        .dropDuplicates(["order_item_id"])
    )
    return items.select(
        "order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_total"
    )


def run():
    cfg = mysql_config()
    spark = build_spark()
    raw_url = jdbc_url(cfg, cfg["raw_db"])
    clean_url = jdbc_url(cfg, cfg["clean_db"])

    products = clean_products(read_jdbc(spark, raw_url, "raw.products")).cache()
    customers = clean_customers(read_jdbc(spark, raw_url, "raw.customers"))
    orders = clean_orders(read_jdbc(spark, raw_url, "raw.orders"))
    items = clean_order_items(read_jdbc(spark, raw_url, "raw.order_items"), products)

    counts = {
        "customers": customers.count(),
        "products": products.count(),
        "orders": orders.count(),
        "order_items": items.count(),
    }

    write_jdbc(customers, clean_url, "clean.customers")
    write_jdbc(products, clean_url, "clean.products")
    write_jdbc(orders, clean_url, "clean.orders")
    write_jdbc(items, clean_url, "clean.order_items")

    print(f"[clean_raw] wrote {counts}")
    spark.stop()


def main():
    run()


if __name__ == "__main__":
    main()
