import csv
from pathlib import Path

from ingestion.generate_sample_data import generate


def test_generate_creates_all_csvs(tmp_path):
    out = generate(output_dir=tmp_path, n_customers=20, n_products=10, n_orders=50)
    for name in ["customers", "products", "orders", "order_items"]:
        path = Path(out) / f"{name}.csv"
        assert path.exists(), f"missing {name}.csv"
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        assert rows, f"{name}.csv is empty"


def test_generate_has_expected_headers(tmp_path):
    out = generate(output_dir=tmp_path, n_customers=5, n_products=5, n_orders=10)
    expected = {
        "customers": {"customer_id", "first_name", "last_name", "email", "city", "state", "signup_date"},
        "products": {"product_id", "product_name", "category", "unit_price", "cost"},
        "orders": {"order_id", "customer_id", "order_date", "status", "channel"},
        "order_items": {"order_item_id", "order_id", "product_id", "quantity", "unit_price"},
    }
    for name, header in expected.items():
        with open(Path(out) / f"{name}.csv", newline="", encoding="utf-8") as f:
            assert set(next(csv.reader(f))) == header
