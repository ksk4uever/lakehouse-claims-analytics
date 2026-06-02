"""Validate the gold marts end-to-end via the local DuckDB runner.

These run the *same* SQL files the Spark pipeline uses, so a green test suite
gives real confidence in the business logic without needing a Spark cluster.
"""
import pytest

from claims_lakehouse.generate_data import generate

duckdb = pytest.importorskip("duckdb")
from claims_lakehouse.local_runner import run  # noqa: E402


@pytest.fixture(scope="module")
def marts(tmp_path_factory):
    raw = tmp_path_factory.mktemp("raw")
    generate(str(raw), n_patients=1500, seed=42)
    return run(str(raw))


def test_all_marts_present(marts):
    assert set(marts) == {
        "readmission_risk",
        "claims_cost_summary",
        "provider_performance",
    }
    for df in marts.values():
        assert len(df) > 0


def test_readmission_rate_is_a_probability(marts):
    df = marts["readmission_risk"]
    assert df["readmission_rate"].between(0, 1).all()
    assert (df["readmissions_30d"] <= df["encounters"]).all()


def test_cost_summary_ratios_are_sane(marts):
    df = marts["claims_cost_summary"]
    # paid should never exceed allowed in aggregate
    assert (df["total_paid"] <= df["total_allowed"] + 1e-6).all()
    assert df["denial_rate"].between(0, 1).all()


def test_no_negative_charges_survive_silver(marts):
    # The cost summary aggregates silver; negative charges injected into raw
    # must have been filtered out, so all totals are non-negative.
    df = marts["claims_cost_summary"]
    assert (df["total_charges"] >= 0).all()
