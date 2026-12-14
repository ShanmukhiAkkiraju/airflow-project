import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from spark_jobs.clean_raw import (  # noqa: E402
    clean_customers,
    clean_order_items,
    clean_orders,
    clean_products,
)


@pytest.fixture(scope="session")
def spark():
    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("retail-tests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as exc:  # pragma: no cover - depends on local Java
        pytest.skip(f"Spark unavailable: {exc}")
    yield session
    session.stop()


def test_clean_customers_dedupes_and_normalizes(spark):
    df = spark.createDataFrame(
        [
            ("1", "  alice ", "SMITH", "  ALICE@EX.COM ", "nyc", " ca ", "2024-01-05"),
            ("1", "alice", "smith", "alice@ex.com", "nyc", "ca", "2024-01-05"),
            ("2", None, "Jones", None, "la", "tx", "2024-02-10"),
        ],
        ["customer_id", "first_name", "last_name", "email", "city", "state", "signup_date"],
    )

    out = clean_customers(df).orderBy("customer_id").collect()
    assert [r.customer_id for r in out] == ["1", "2"]
    alice = out[0]
    assert alice.first_name == "Alice"
    assert alice.last_name == "Smith"
    assert alice.email == "alice@ex.com"
    assert alice.state == "CA"


def test_clean_orders_filters_invalid_status(spark):
    df = spark.createDataFrame(
        [
            ("1", "10", "2024-01-01", " COMPLETED ", "WEB"),
            ("2", "11", "2024-01-02", "unknown", "web"),
            ("3", "12", "2024-01-03", "pending", "mobile"),
            ("3", "12", "2024-01-03", "pending", "mobile"),
        ],
        ["order_id", "customer_id", "order_date", "status", "channel"],
    )

    rows = {r.order_id: r for r in clean_orders(df).collect()}
    assert set(rows) == {"1", "3"}
    assert rows["1"].status == "completed"
    assert rows["1"].channel == "web"


def test_clean_order_items_computes_line_total(spark):
    products = clean_products(
        spark.createDataFrame(
            [("p1", "x", "A", 9.5, 4.0)],
            ["product_id", "product_name", "category", "unit_price", "cost"],
        )
    )
    items = spark.createDataFrame(
        [
            ("i1", "o1", "p1", "3", None),
            ("i2", "o1", "p1", "0", "5.0"),
            ("i1", "o1", "p1", "3", None),
        ],
        ["order_item_id", "order_id", "product_id", "quantity", "unit_price"],
    )

    out = clean_order_items(items, products).collect()
    assert len(out) == 1
    row = out[0]
    assert row.order_item_id == "i1"
    assert row.quantity == 3
    assert float(row.unit_price) == 9.5
    assert float(row.line_total) == 28.5
