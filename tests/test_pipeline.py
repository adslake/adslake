"""End-to-end checks against the generator's ground truth."""

from __future__ import annotations

import shutil
import warnings
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from adslake.bootstrap import FakeAdsApi, bootstrap_gaps
from adslake.generator import generate
from adslake.ingest import LocalStore, run_ingest
from adslake.lake import Lake
from adslake.schema import PERFORMANCE, to_column

warnings.filterwarnings("ignore", message="Delete operation did not match any records")

KEY = PERFORMANCE.dimension_columns
METRICS = PERFORMANCE.metric_columns


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    out = tmp_path_factory.mktemp("stream")
    stats = generate(out, days=4, seed=11)
    lake = Lake(out / "lake")
    first = run_ingest(lake, LocalStore(out / "bucket"))
    return out, lake, stats, first


def _truth_live(out: Path) -> dict:
    t = pq.read_table(out / "truth" / "performance.parquet")
    t = t.rename_columns([to_column(c) for c in t.column_names])
    return {tuple(r[k] for k in KEY): tuple(r[m] for m in METRICS)
            for r in t.to_pylist() if r["metric_impressions"] is not None}


def _lake_live(lake: Lake) -> dict:
    t = lake.duck().sql(f"select {', '.join(KEY + METRICS)} from performance").arrow()
    if hasattr(t, "read_all"):
        t = t.read_all()
    return {tuple(r[k] for k in KEY): tuple(r[m] for m in METRICS) for r in t.to_pylist()}


def test_merged_state_equals_truth(world):
    out, lake, stats, first = world
    assert stats["duplicates"] > 0 and stats["tombstones"] > 0 and stats["out_of_order"] == 1
    assert first["objects"] == first["listed"] == stats["objects"]
    assert _lake_live(lake) == _truth_live(out)
    # merged objects were moved to the archive; nothing unmerged is left in the bucket
    assert LocalStore(out / "bucket").list_pending() == []
    assert first["archived"] == stats["objects"]


def test_tombstones_are_kept_not_resurrected(world):
    _, lake, stats, _ = world
    n = lake.duck().execute("select count(*) from ads_analytic where is_deleted").fetchone()[0]
    assert n > 0
    # every tombstone has all metrics null
    bad = lake.duck().execute(
        f"select count(*) from ads_analytic where is_deleted and coalesce({', '.join(METRICS)}) is not null"
    ).fetchone()[0]
    assert bad == 0


def test_crash_before_archive_is_noop(world):
    """A run merged and wrote the ledger, then crashed before archiving: objects are back in place."""
    out, lake, _, _ = world
    before = lake.analytic().current_snapshot().snapshot_id
    bucket = out / "bucket"
    shutil.copytree(bucket / "archive", bucket, dirs_exist_ok=True)
    shutil.rmtree(bucket / "archive")
    again = run_ingest(lake, LocalStore(bucket))
    assert again["objects"] == 0 and again["already_merged"] == again["listed"] > 0
    assert lake.analytic().current_snapshot().snapshot_id == before
    assert LocalStore(bucket).list_pending() == []


def test_merge_without_ledger_is_noop(world):
    """A crash after merge but before the ledger write: the retry must change nothing."""
    out, lake, _, _ = world
    import pyarrow as pa
    uri, = lake.duck().execute(
        "select uri from ingest_files where dataset_id = 'ads-performance-v1' limit 1").fetchone()
    t = LocalStore(out / "bucket").read(uri)
    t = t.append_column("meta_source_uri", pa.array([uri] * t.num_rows, pa.string()))
    assert lake.merge_analytic(t)["written"] == 0
    assert _lake_live(lake) == _truth_live(out)


def test_metadata_gap_and_bootstrap(world):
    out, lake, stats, _ = world
    con = lake.duck()
    missing = con.execute("select count(*) from missing_metadata").fetchone()[0]
    assert missing > 0  # Stream alone leaves gaps
    res = bootstrap_gaps(lake, FakeAdsApi(out / "api"))
    assert res["fetched"] == missing
    con = lake.duck()
    assert con.execute("select count(*) from missing_metadata").fetchone()[0] == 0
    assert con.execute("select count(*) from campaign_daily where campaign_name is null").fetchone()[0] == 0


def test_stream_entity_versions_out_of_order(world):
    """Latest stream payload per entity equals the API's current state (edits only go forward)."""
    out, lake, _, _ = world
    import json
    api = FakeAdsApi(out / "api").by_key
    rows = lake.duck().execute(
        "select doc_type, doc_id, payload from ads_metadata where payload is not null"
    ).fetchall()
    assert rows
    for et, eid, payload in rows:
        assert json.loads(payload) == api[(et, eid)]


def test_sponsored_products(world):
    """SP rows merge alongside DSP and get names, keywords and daily budgets after bootstrap."""
    out, lake, _, _ = world
    bootstrap_gaps(lake, FakeAdsApi(out / "api"))  # idempotent if the gap test already ran
    con = lake.duck()
    sp = con.execute("""select count(*), count(flight_id) from performance
                        where ad_product_value = 'SPONSORED_PRODUCTS'""").fetchone()
    assert sp[0] > 0 and sp[1] == 0  # SP rows have no flight
    assert con.execute("""select count(*) from target_daily
                          where ad_product = 'SPONSORED_PRODUCTS' and target is null""").fetchone()[0] == 0
    kinds = {r[0] for r in con.execute("""select distinct target_type from target_daily
                                         where ad_product = 'SPONSORED_PRODUCTS'""").fetchall()}
    assert kinds == {"KEYWORD", "PRODUCT_TARGET"}
    budget = con.execute("""select count(*), count(daily_budget), sum(spend)
                            from campaign_budget_daily""").fetchone()
    assert budget[0] > 0 and budget[0] == budget[1] and budget[2] > 0
    # SP spend in the budget view equals SP spend in the performance table
    a = con.execute("select round(sum(spend), 2) from campaign_budget_daily").fetchone()[0]
    b = con.execute("""select round(sum(metric_total_cost), 2) from performance
                       where ad_product_value = 'SPONSORED_PRODUCTS'""").fetchone()[0]
    assert abs(a - b) < 0.05


def test_dimensions_key_is_unique_and_stable(world):
    """One row per dimensions_key; a new delivered column is added without changing existing keys."""
    out, lake, _, _ = world
    import pyarrow as pa
    con = lake.duck()
    assert con.execute("select count(*) - count(distinct dimensions_key) from ads_analytic").fetchone()[0] == 0
    uri, = con.execute(
        "select uri from ingest_files where dataset_id = 'ads-performance-v1' limit 1").fetchone()
    t = LocalStore(out / "bucket").read(uri)
    t = t.append_column("placement.value", pa.nulls(t.num_rows, pa.string()))
    t = t.append_column("meta_source_uri", pa.array([uri] * t.num_rows, pa.string()))
    res = lake.merge_analytic(t)
    assert res["columns_added"] == ["placement_value"] and res["written"] == 0
    assert "placement_value" in lake.analytic().schema().column_names
    assert _lake_live(lake) == _truth_live(out)
