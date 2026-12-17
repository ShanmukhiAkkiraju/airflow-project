import csv
from pathlib import Path

from ingestion import fetch_api_data
from ingestion.fetch_api_data import build_dataset, write_csvs

USERS = [
    {
        "id": 1,
        "firstName": "Emily",
        "lastName": "Johnson",
        "email": "emily@example.com",
        "address": {"city": "Phoenix", "state": "Arizona"},
    }
]
PRODUCTS = [
    {"id": 10, "title": "Blue Frock", "category": "tops", "price": 29.99},
    {"id": 11, "title": "Bad Price", "category": "misc", "price": 0},
]
CARTS = [
    {
        "id": 1,
        "userId": 1,
        "products": [
            {"id": 10, "price": 29.99, "quantity": 2},
            {"id": 10, "price": 29.99, "quantity": 0},
        ],
    }
]


def test_build_dataset_maps_api_fields():
    data = build_dataset(USERS, PRODUCTS, CARTS)

    customer = data["customers"][0]
    assert customer[0] == 1
    assert customer[1] == "Emily"
    assert customer[4] == "Phoenix"
    assert customer[5] == "Arizona"
    assert len(customer[6]) == 10

    assert len(data["products"]) == 1
    assert data["products"][0][3] == 29.99
    assert data["products"][0][4] > 0

    order = data["orders"][0]
    assert order[0] == 1
    assert order[1] == 1
    assert order[3] in fetch_api_data.STATUSES
    assert order[4] in fetch_api_data.CHANNELS

    assert data["order_items"] == [[1, 1, 10, 2, 29.99]]


def test_write_csvs_matches_pipeline_headers(tmp_path):
    out = write_csvs(build_dataset(USERS, PRODUCTS, CARTS), tmp_path)
    for table, header in fetch_api_data.HEADERS.items():
        path = Path(out) / f"{table}.csv"
        assert path.exists()
        with open(path, newline="", encoding="utf-8") as f:
            assert next(csv.reader(f)) == header


def test_fetch_or_generate_falls_back_when_api_fails(tmp_path, monkeypatch):
    def boom(output_dir):
        raise OSError("network down")

    monkeypatch.setattr(fetch_api_data, "fetch", boom)
    calls = {}

    def fake_generate(output_dir):
        calls["dir"] = output_dir
        return output_dir

    from ingestion import generate_sample_data; monkeypatch.setattr(generate_sample_data, "generate", fake_generate)
    result = fetch_api_data.fetch_or_generate(tmp_path)
    assert result == tmp_path
    assert calls["dir"] == tmp_path
