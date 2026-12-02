from decimal import Decimal

from reconciler import business_hash, serving_matches
from watchlist import is_terminal


def test_hash_ignores_ingestion_metadata_and_key_order():
    a = {"order_code": "A", "status": "delivering", "weight": 100}
    b = {"weight": 100, "status": "delivering", "order_code": "A", "ingested_at": "later"}
    assert business_hash(a) == business_hash(b)
    b["weight"] = 200
    assert business_hash(a) != business_hash(b)


def test_return_process_and_delivery_failure_remain_open():
    for status in (
        "delivery_fail",
        "return_fail",
        "waiting_to_return",
        "return",
        "returning",
        "return_transporting",
        "return_sorting",
    ):
        assert not is_terminal(status)
    for status in ("delivered", "returned", "cancel", "exception", "lost", "damage", "scrap"):
        assert is_terminal(status)


def test_serving_matches_handles_naive_and_aware_timestamps():
    class FakeServingTable:
        def query(self, **_kwargs):
            return {
                "Items": [
                    {
                        "pk": "ORDER#ORD-1",
                        "sk": "2026-12-01",
                        "status": "in_transit",
                        "updated_at": "2026-12-01T10:00:00+00:00",
                        "weight": Decimal("500"),
                    }
                ]
            }

    naive_order = {
        "order_code": "ORD-1",
        "status": "delivering",
        "updated_at": "2026-12-01T10:00:00",
        "weight": 500,
    }
    assert serving_matches(FakeServingTable(), naive_order) is True
