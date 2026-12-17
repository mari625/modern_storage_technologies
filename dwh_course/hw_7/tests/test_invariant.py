import json
import os
import pytest

STATS = os.path.join("results", "split_stats.json")


@pytest.fixture(scope="module")
def stats():
    with open(STATS) as f:
        return json.load(f)


def test_no_overlap(stats):
    assert stats["train_valid_overlap"] == 0
    assert stats["valid_test_overlap"] == 0
    assert stats["train_test_overlap"] == 0


def test_time_order(stats):
    assert stats["train_valid_time_violations"] == 0
    assert stats["valid_test_time_violations"] == 0


def test_row_count_conservation(stats):
    assert stats["rows_source"] == stats["rows_train"] + stats["rows_valid"] + stats["rows_test"]


def test_cold_start_computed(stats):
    cs = stats["cold_start"]
    assert cs["users_total"] > 0
    assert cs["users_in_train"] > 0
    assert cs["items_total"] > 0
    assert 0.0 <= cs["share_users_cold_start_test"] <= 1.0
    assert 0.0 <= cs["share_items_cold_start_test"] <= 1.0