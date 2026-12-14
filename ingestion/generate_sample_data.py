"""Generate realistic-but-messy sample CSVs used by the pipeline.

The output is deliberately dirty (duplicate rows, casing/whitespace issues,
null emails, invalid quantities/statuses) so the PySpark cleaning stage has
something meaningful to fix.
"""

import csv
import random
from datetime import date, timedelta
from pathlib import Path

from faker import Faker

from ingestion.config import RAW_DATA_DIR

SEED = 42
CATEGORIES = ["Electronics", "Home", "Grocery", "Fashion", "Sports", "Toys"]
CHANNELS = ["web", "mobile", "store"]
STATUSES = ["completed", "pending", "cancelled", "returned"]
STATES = ["CA", "NY", "TX", "WA", "FL", "IL", "MA", "GA", "AZ", "CO"]


def _write(path: Path, header, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)


def _duplicate(rows, n):
    """Append up to ``n`` duplicated rows (copies, not references)."""
    if not rows:
        return rows
    return rows + [list(row) for row in random.sample(rows, min(n, len(rows)))]


def generate(output_dir=RAW_DATA_DIR, n_customers=500, n_products=200, n_orders=5000):
    fake = Faker()
    Faker.seed(SEED)
    random.seed(SEED)
    output_dir = Path(output_dir)

    # ---- customers -------------------------------------------------------
    customers = []
    for cid in range(1, n_customers + 1):
        first, last = fake.first_name(), fake.last_name()
        email = f"{first}.{last}@example.com".lower()
        if random.random() < 0.05:
            email = None
        if random.random() < 0.10:
            first = f"  {first.upper()} "
        customers.append(
            [
                cid,
                first,
                last,
                email,
                fake.city(),
                random.choice(STATES),
                fake.date_between(start_date="-2y", end_date="today").isoformat(),
            ]
        )
    customers = _duplicate(customers, 15)
    _write(
        output_dir / "customers.csv",
        ["customer_id", "first_name", "last_name", "email", "city", "state", "signup_date"],
        customers,
    )

    # ---- products --------------------------------------------------------
    products = []
    for pid in range(1, n_products + 1):
        price = round(random.uniform(5, 500), 2)
        cost = round(price * random.uniform(0.4, 0.8), 2)
        name = fake.word().capitalize() + " " + random.choice(["Pro", "Max", "Lite", "Plus", "Mini"])
        category = random.choice(CATEGORIES)
        if random.random() < 0.15:
            category = f" {category.lower()} "
        products.append([pid, name, category, price, cost])
    products = _duplicate(products, 8)
    _write(output_dir / "products.csv", ["product_id", "product_name", "category", "unit_price", "cost"], products)

    # ---- orders ----------------------------------------------------------
    start = date.today() - timedelta(days=180)
    orders = []
    for oid in range(1, n_orders + 1):
        status = random.choice(STATUSES)
        r = random.random()
        if r < 0.05:
            status = status.upper()
        elif r < 0.10:
            status = f" {status} "
        orders.append(
            [
                oid,
                random.randint(1, n_customers),
                (start + timedelta(days=random.randint(0, 180))).isoformat(),
                status,
                random.choice(CHANNELS),
            ]
        )
    orders = _duplicate(orders, 25)

    # ---- order_items -----------------------------------------------------
    items = []
    item_id = 1
    for order in orders[:n_orders]:
        for _ in range(random.randint(1, 4)):
            qty = random.randint(1, 5)
            if random.random() < 0.03:
                qty = random.choice([0, -1])
            items.append([item_id, order[0], random.randint(1, n_products), qty, round(random.uniform(5, 500), 2)])
            item_id += 1
    items = _duplicate(items, 40)

    _write(
        output_dir / "orders.csv",
        ["order_id", "customer_id", "order_date", "status", "channel"],
        orders,
    )
    _write(
        output_dir / "order_items.csv",
        ["order_item_id", "order_id", "product_id", "quantity", "unit_price"],
        items,
    )

    print(f"Wrote sample data to {output_dir}")
    return output_dir


def main():
    generate()


if __name__ == "__main__":
    main()
