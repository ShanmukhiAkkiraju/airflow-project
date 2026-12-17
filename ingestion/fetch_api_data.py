"""Fetch retail data from the free DummyJSON REST API into the raw CSV zone.

The DummyJSON public API (https://dummyjson.com) requires no API key and exposes
``users``, ``products`` and ``carts`` (orders with line items).  The response is
mapped onto the same CSV schema produced by ``generate_sample_data`` so the
downstream MySQL / Spark / dbt stages stay unchanged.  Some columns that the
API does not provide (``signup_date``, ``order_date``, ``status``, ``channel``,
product ``cost``) are derived deterministically from record ids so runs are
reproducible.  If the API is unreachable, callers can fall back to synthetic
Faker data.
"""

import csv
import json
import sys
from datetime import date, timedelta
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

from ingestion.config import RAW_DATA_DIR

BASE_URL = "https://dummyjson.com"
PAGE_LIMIT = 100
STATUSES = ["completed", "pending", "cancelled", "returned"]
CHANNELS = ["web", "mobile", "store"]
HEADERS = {
    "customers": ["customer_id", "first_name", "last_name", "email", "city", "state", "signup_date"],
    "products": ["product_id", "product_name", "category", "unit_price", "cost"],
    "orders": ["order_id", "customer_id", "order_date", "status", "channel"],
    "order_items": ["order_item_id", "order_id", "product_id", "quantity", "unit_price"],
}


def _fetch_json(path):
    req = Request(
        f"{BASE_URL}{path}",
        headers={"Accept": "application/json", "User-Agent": "retail-pipeline/1.0"},
    )
    with urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_all(endpoint, key):
    """Fetch every page of a DummyJSON collection endpoint."""
    items = []
    skip = 0
    while True:
        payload = _fetch_json(f"/{endpoint}?limit={PAGE_LIMIT}&skip={skip}")
        batch = payload.get(key, [])
        items.extend(batch)
        skip += len(batch)
        if not batch or skip >= int(payload.get("total", 0)):
            return items


def _derive_date(seed, span_days):
    return (date.today() - timedelta(days=seed % span_days)).isoformat()


def build_dataset(users, products, carts):
    """Map DummyJSON API payloads onto the four pipeline tables."""
    customer_rows = []
    for user in users:
        address = user.get("address") or {}
        customer_rows.append(
            [
                user["id"],
                user.get("firstName") or "",
                user.get("lastName") or "",
                user.get("email"),
                address.get("city") or "",
                address.get("state") or "",
                _derive_date(int(user["id"]) * 7, 730),
            ]
        )

    product_rows = []
    product_prices = {}
    for product in products:
        price = round(float(product.get("price") or 0), 2)
        if price <= 0:
            continue
        product_prices[int(product["id"])] = price
        product_rows.append(
            [
                product["id"],
                product.get("title") or "",
                product.get("category") or "",
                price,
                round(price * 0.6, 2),
            ]
        )

    order_rows = []
    item_rows = []
    item_id = 1
    for cart in carts:
        cart_id = int(cart["id"])
        order_rows.append(
            [
                cart_id,
                cart.get("userId"),
                _derive_date(cart_id, 180),
                STATUSES[cart_id % len(STATUSES)],
                CHANNELS[cart_id % len(CHANNELS)],
            ]
        )
        for line in cart.get("products") or []:
            quantity = int(line.get("quantity") or 0)
            if quantity <= 0:
                continue
            pid = int(line["id"])
            price = line.get("price")
            price = product_prices.get(pid, 0.0) if price is None else float(price)
            item_rows.append([item_id, cart_id, pid, quantity, round(price, 2)])
            item_id += 1

    return {
        "customers": customer_rows,
        "products": product_rows,
        "orders": order_rows,
        "order_items": item_rows,
    }


def write_csvs(dataset, output_dir=RAW_DATA_DIR):
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    for table, header in HEADERS.items():
        path = output_dir / f"{table}.csv"
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(dataset.get(table, []))
    counts = {table: len(dataset.get(table, [])) for table in HEADERS}
    print(f"[fetch_api_data] wrote {counts} to {output_dir}")
    return output_dir


def fetch(output_dir=RAW_DATA_DIR):
    users = fetch_all("users", "users")
    products = fetch_all("products", "products")
    carts = fetch_all("carts", "carts")
    if not (users and products and carts):
        raise RuntimeError("DummyJSON returned an incomplete payload")
    return write_csvs(build_dataset(users, products, carts), output_dir)


def fetch_or_generate(output_dir=RAW_DATA_DIR):
    """Try the free API first; fall back to synthetic Faker CSVs on failure."""
    try:
        return fetch(output_dir)
    except (URLError, OSError, RuntimeError, ValueError) as exc:
        print(f"[fetch_api_data] API unavailable ({exc}); falling back to sample data", file=sys.stderr)
        from ingestion.generate_sample_data import generate

        return generate(output_dir=output_dir)


def main():
    if "--fallback" in sys.argv[1:]:
        fetch_or_generate()
    else:
        fetch()


if __name__ == "__main__":
    main()
