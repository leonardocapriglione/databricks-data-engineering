import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from medallion.io import Storage  # noqa: E402
from medallion.pipeline import get_spark, run  # noqa: E402
from medallion.synthetic_data import generate  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = get_spark("tests")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def result(spark, tmp_path_factory):
    raw = tmp_path_factory.mktemp("raw")
    out = tmp_path_factory.mktemp("lakehouse")
    stats = generate(raw, n_customers=100, n_orders=1000, seed=7)
    storage = Storage(base_path=str(out))
    summary = run(spark, str(raw), storage)
    return stats, summary, storage


def test_bad_rows_are_quarantined(result):
    stats, summary, _ = result
    assert summary["quarantined_orders"] > 0
    assert summary["bronze_orders"] == stats["orders"]


def test_silver_is_deduplicated(result):
    stats, summary, _ = result
    expected_max = stats["orders"] - stats["injected"]["duplicates"]
    assert summary["silver_orders"] <= expected_max


def test_gold_revenue_only_counts_completed(spark, result):
    _, _, storage = result
    silver = storage.read(spark, "silver", "orders")
    gold = storage.read(spark, "gold", "daily_revenue")
    expected = silver.filter("status = 'completed'").agg({"amount": "sum"}).first()[0]
    actual = gold.agg({"revenue": "sum"}).first()[0]
    assert actual == pytest.approx(expected)
