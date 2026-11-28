"""Command line: ``adslake demo``, ``adslake generate``, ``adslake ingest``, ``adslake query``."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

from .bootstrap import FakeAdsApi, bootstrap_gaps
from .generator import generate
from .ingest import LocalQueue, LocalStore, run_ingest
from .lake import Lake


def _print(con, sql: str, title: str) -> None:
    print(f"\n== {title}\n{sql.strip()}\n")
    print(con.sql(sql))


def cmd_generate(a) -> None:
    print(json.dumps(generate(a.out, days=a.days, seed=a.seed), indent=1))


def cmd_ingest(a) -> None:
    out = Path(a.out)
    lake = Lake(out / "lake")
    print(json.dumps(run_ingest(lake, LocalQueue(out / "queue"), LocalStore(out / "bucket")),
                     indent=1, default=str))


def cmd_bootstrap(a) -> None:
    out = Path(a.out)
    print(json.dumps(bootstrap_gaps(Lake(out / "lake"), FakeAdsApi(out / "api")), indent=1))


def cmd_query(a) -> None:
    print(Lake(Path(a.out) / "lake").duck().sql(a.sql))


def cmd_demo(a) -> None:
    out = Path(a.out)
    if out.exists():
        shutil.rmtree(out)
    print("1/4 generating synthetic Stream v2 deliveries (Amazon DSP + Sponsored Products)...")
    print(json.dumps(generate(out, days=a.days, seed=a.seed), indent=1))
    lake = Lake(out / "lake")
    print("\n2/4 ingesting (dedupe, versions, tombstones, out-of-order)...")
    print(json.dumps(run_ingest(lake, LocalQueue(out / "queue"), LocalStore(out / "bucket")),
                     indent=1, default=str))
    con = lake.duck()
    _print(con, "select entity_type, count(*) as missing from missing_metadata group by 1 order by 1",
           "metadata gaps: entities in performance that Stream never sent")
    print("\n3/4 bootstrapping missing metadata from the Ads API...")
    print(json.dumps(bootstrap_gaps(lake, FakeAdsApi(out / "api")), indent=1))
    con = lake.duck()
    print("\n4/4 report-ready views")
    _print(con, """
        select date, campaign_name, currency, impressions, clicks, cost, purchases, sales, roas
        from campaign_daily
        where date = (select max(date) from campaign_daily where advertiser_id = 'ADV-US-1')
        order by cost desc limit 8""", "campaign_daily (latest full day)")
    _print(con, """
        select campaign_name, flight_id, start_date, end_date, currency, budget, spend, pct_spent
        from flight_pacing order by campaign_name, start_date limit 8""", "flight_pacing")
    _print(con, """
        select date, campaign_name, currency, daily_budget, spend, pct_of_budget
        from campaign_budget_daily
        where date = (select cast(max(date)::date - 1 as varchar) from campaign_budget_daily)
        order by pct_of_budget desc""", "campaign_budget_daily (Sponsored Products, last full day)")
    _print(con, """
        select campaign_name, target, target_type, match_type,
               sum(clicks) as clicks, round(sum(cost), 2) as cost, round(sum(sales), 2) as sales,
               round(100 * sum(cost) / nullif(sum(sales), 0), 1) as acos_pct
        from target_daily where ad_product = 'SPONSORED_PRODUCTS'
        group by all order by cost desc limit 8""", "target_daily (Sponsored Products keywords and targets)")
    _print(con, "select * from freshness", "freshness")
    print(f"\nLake: {out / 'lake'}  -  try: adslake query --out {out} \"select * from campaign_daily limit 5\"")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="adslake")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name, fn in [("demo", cmd_demo), ("generate", cmd_generate), ("ingest", cmd_ingest),
                     ("bootstrap", cmd_bootstrap), ("query", cmd_query)]:
        s = sub.add_parser(name)
        s.add_argument("--out", default="./adslake-demo")
        if name in ("demo", "generate"):
            s.add_argument("--days", type=int, default=10)
            s.add_argument("--seed", type=int, default=7)
        if name == "query":
            s.add_argument("sql")
        s.set_defaults(fn=fn)
    a = p.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
