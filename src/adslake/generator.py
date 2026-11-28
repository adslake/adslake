"""Synthetic Stream v2 deliveries for an Amazon DSP + Sponsored Products demo.

Produces, under ``out_dir``:

- ``bucket/``  Parquet objects laid out like a Stream destination bucket (Hive-style keys);
- ``queue/``   one JSON file per SQS notification Stream would send (kept for reference; AdsLake
               finds new objects by listing the bucket and does not need them);
- ``api/``     what the Ads API would return for every entity (used for metadata bootstrap);
- ``truth/``   the expected merged state, used by tests.

The data exercises the hard parts of Stream: duplicated notifications, deliveries split across
notifications, restatements (higher batch versions), tombstones (all metrics null), a mutable
dimension change (tombstone of the old key + create of the new one) and out-of-order versions.

Two advertisers run Amazon DSP (campaigns, flights, ad groups, targets) and one runs Sponsored
Products (campaigns with daily budgets, ad groups, keywords and auto/product targets). All of them
deliver into the same ``ads-performance-v1`` dataset; in this demo SP rows leave the DSP-only
dimensions (flight, supply source, device) empty.

Metadata: Stream v2 entity datasets are not publicly documented. We model them as Parquet objects
with one row per entity version and a raw JSON payload (dataset ids ``dsp-entities-v0`` and
``sp-entities-v0`` are ours). Entity payloads follow the public Ads API field names (DSP and
Sponsored Products v3), plus ``advertiserId`` and ``adProduct`` stamped by the API client.
As in real life, Stream only sends entities that changed after subscribing; the rest exist only in
the API, which is the gap the bootstrap step fills.
"""

from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from .schema import PERFORMANCE

BUCKET = "demo-stream-bucket"
DSP, SP = "AMAZON_DSP", "SPONSORED_PRODUCTS"
ENTITY_DATASETS = {DSP: "dsp-entities-v0", SP: "sp-entities-v0"}

ADVERTISERS = [
    {"id": "ADV-EU-1", "name": "Nordic Outdoor GmbH", "tz": "Europe/Berlin", "currency": "EUR",
     "product": DSP},
    {"id": "ADV-US-1", "name": "Sunny Snacks Inc.", "tz": "America/Los_Angeles", "currency": "USD",
     "product": DSP},
    {"id": "ADV-UK-1", "name": "Brightside Home Ltd", "tz": "Europe/London", "currency": "GBP",
     "product": SP},
]
SUPPLY = ["Amazon O&O", "Third-party exchange"]
DEVICES = ["DESKTOP", "PHONE", "CONNECTED_TV"]
SP_KEYWORDS = ["bamboo bath mat", "non slip bath mat", "bath mat set", "shower mat",
               "teak bath mat", "quick dry bath rug", "bathroom rug washable", "memory foam bath mat"]
SP_AUTO_GROUPS = ["QUERY_HIGH_REL_MATCHES", "QUERY_BROAD_REL_MATCHES",
                  "ASIN_SUBSTITUTE_RELATED", "ASIN_ACCESSORY_RELATED"]


@dataclass
class World:
    entities: dict  # (type, id) -> dict(payload incl. ids)
    ad_groups: list  # dicts with advertiser, campaign, flights, ads, targets


def _build_world(rng: random.Random, start: date, days: int) -> World:
    entities: dict = {}
    ad_groups = []
    for adv in ADVERTISERS:
        if adv["product"] == SP:
            _build_sp(rng, adv, start, entities, ad_groups)
            continue
        for c in range(3):
            cid = f"{adv['id']}-C{c + 1}"
            mid = start + timedelta(days=days // 2)
            flights = [
                {"flightId": f"{cid}-F1", "startDate": start.isoformat(),
                 "endDate": (mid - timedelta(days=1)).isoformat(),
                 "budget": {"amount": rng.choice([8000, 10000, 12000]), "currency": adv["currency"]}},
                {"flightId": f"{cid}-F2", "startDate": mid.isoformat(),
                 "endDate": (start + timedelta(days=days + 30)).isoformat(),
                 "budget": {"amount": rng.choice([50000, 60000, 75000]), "currency": adv["currency"]}},
            ]
            entities[("campaign", cid)] = {
                "campaignId": cid, "advertiserId": adv["id"], "adProduct": DSP,
                "name": f"{adv['name'].split()[0]} — {['Q4 Awareness', 'Holiday Retargeting', 'Always-on Prospecting'][c]}",
                "deliveryStatus": "DELIVERING",
                "currencyCode": adv["currency"], "timeZone": adv["tz"],
                "flights": flights,
            }
            for f in flights:
                entities[("flight", f["flightId"])] = {**f, "campaignId": cid, "advertiserId": adv["id"],
                                                     "adProduct": DSP}
            for g in range(2):
                gid = f"{cid}-G{g + 1}"
                ads = [f"{gid}-A{a + 1}" for a in range(2)]
                targets = [f"{gid}-T{t + 1}" for t in range(2)]
                entities[("ad_group", gid)] = {
                    "adGroupId": gid, "campaignId": cid, "advertiserId": adv["id"], "adProduct": DSP,
                    "name": f"{['In-market', 'Lookalike'][g]} {c + 1}",
                    "deliveryStatus": "DELIVERING", "bid": {"baseBid": rng.choice([2.5, 4.0, 6.5])},
                }
                for tid in targets:
                    entities[("target", tid)] = {
                        "targetId": tid, "adGroupId": gid, "advertiserId": adv["id"], "adProduct": DSP,
                        "type": rng.choice(["AUDIENCE", "CONTENT_CATEGORY", "DOMAIN"]),
                        "state": "ENABLED",
                    }
                ad_groups.append({"adv": adv, "campaign": cid, "flights": flights,
                                  "ad_group": gid, "ads": ads, "targets": targets})
    return World(entities, ad_groups)


def _build_sp(rng: random.Random, adv: dict, start: date, entities: dict, ad_groups: list) -> None:
    """Sponsored Products: daily-budget campaigns, ad groups, keywords and auto targets."""
    brand = adv["name"].split()[0]
    for c, (label, targeting) in enumerate([("Brand Defense", "MANUAL"), ("Category Exact", "MANUAL"),
                                            ("Auto Discovery", "AUTO")]):
        cid = f"{adv['id']}-SP-C{c + 1}"
        entities[("campaign", cid)] = {
            "campaignId": cid, "advertiserId": adv["id"], "adProduct": SP,
            "name": f"{brand} — {label}", "state": "ENABLED", "targetingType": targeting,
            "startDate": start.isoformat(),
            "budget": {"budget": rng.choice([80.0, 120.0, 150.0]), "budgetType": "DAILY"},
        }
        for g in range(2):
            gid = f"{cid}-G{g + 1}"
            ads = [f"{gid}-A{a + 1}" for a in range(2)]
            targets = [f"{gid}-T{t + 1}" for t in range(2)]
            entities[("ad_group", gid)] = {
                "adGroupId": gid, "campaignId": cid, "advertiserId": adv["id"], "adProduct": SP,
                "name": f"{['Core', 'Long tail'][g]} {c + 1}", "state": "ENABLED",
                "defaultBid": rng.choice([0.45, 0.8, 1.2]),
            }
            for tid in targets:
                common = {"adGroupId": gid, "campaignId": cid, "advertiserId": adv["id"],
                          "adProduct": SP, "state": "ENABLED", "bid": rng.choice([0.5, 0.9, 1.4])}
                if targeting == "MANUAL":
                    entities[("target", tid)] = {"keywordId": tid, **common,
                                                 "keywordText": rng.choice(SP_KEYWORDS),
                                                 "matchType": rng.choice(["EXACT", "PHRASE", "BROAD"])}
                else:
                    entities[("target", tid)] = {"targetId": tid, **common, "expressionType": "AUTO",
                                                 "expression": [{"type": rng.choice(SP_AUTO_GROUPS)}]}
            ad_groups.append({"adv": adv, "campaign": cid, "flights": [],
                              "ad_group": gid, "ads": ads, "targets": targets})


def _flight_for(flights: list, d: date) -> str | None:
    if not flights:
        return None
    for f in flights:
        if date.fromisoformat(f["startDate"]) <= d <= date.fromisoformat(f["endDate"]):
            return f["flightId"]
    return flights[-1]["flightId"]


def _metrics(rng: random.Random) -> dict:
    imps = rng.randint(200, 5000)
    cost = round(imps / 1000 * rng.uniform(3, 12), 4)
    purchases = rng.randint(0, 6)
    return {
        "metric.impressions": imps,
        "metric.viewableImpressions": int(imps * rng.uniform(0.5, 0.8)),
        "metric.clicks": rng.randint(0, imps // 100),
        "metric.totalCost": cost,
        "metric.supplyCost": round(cost * 0.7, 4),
        "metric.totalFees": round(cost * 0.1, 4),
        "metric.purchases": purchases,
        "metric.sales": round(purchases * rng.uniform(15, 60), 2),
        "metric.unitsSold": purchases + rng.randint(0, 2),
    }


def _metrics_sp(rng: random.Random) -> dict:
    """Sponsored Products: cost is clicks x CPC; no viewability, supply cost or fees."""
    imps = rng.randint(20, 250)
    clicks = int(imps * rng.uniform(0.002, 0.008) + rng.random())  # stochastic rounding
    purchases = sum(rng.random() < 0.1 for _ in range(clicks))
    return {
        "metric.impressions": imps,
        "metric.viewableImpressions": None,
        "metric.clicks": clicks,
        "metric.totalCost": round(clicks * rng.uniform(0.4, 1.6), 4),
        "metric.supplyCost": None,
        "metric.totalFees": None,
        "metric.purchases": purchases,
        "metric.sales": round(purchases * rng.uniform(15, 45), 2),
        "metric.unitsSold": purchases + (rng.randint(0, 1) if purchases else 0),
    }


def _tombstone() -> dict:
    return {c: None for c in (f.delivered for f in PERFORMANCE.by_role("metric"))}


def _key(row: dict) -> tuple:
    return tuple(row[f.delivered] for f in PERFORMANCE.by_role("key"))


class _Writer:
    def __init__(self, out: Path):
        self.out = out
        self.seq = 0
        (out / "queue").mkdir(parents=True, exist_ok=True)

    def write_object(self, dataset: str, utc_hour: datetime, version: int, rows: list[dict],
                     schema: pa.Schema) -> str:
        key = (f"streamDatasetId={dataset}/granularity=hourly/year={utc_hour:%Y}/month={utc_hour:%m}/"
               f"day={utc_hour:%d}/hour={utc_hour:%H}/streamBatchVersion={version}/"
               f"{uuid.uuid4().hex[:12]}-part-00001-{uuid.uuid4()}-c000.snappy.parquet")
        path = self.out / "bucket" / key
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, compression="snappy")
        return f"s3://{BUCKET}/{key}"

    def notify(self, dataset: str, utc_hour: datetime, version: int, uris: list[str]) -> dict:
        msg = {
            "streamDeliveryId": uuid.uuid4().hex,
            "streamDataset": {"streamDatasetId": dataset, "name": dataset.rsplit("-v", 1)[0],
                              "version": dataset.rsplit("-v", 1)[1]},
            "payload": {"batchedS3DataUris": {
                "streamBatch": {"streamBatchId": uuid.uuid4().hex,
                                "startDateTime": utc_hour.strftime("%Y-%m-%dT%H:00:00Z"),
                                "endDateTime": (utc_hour + timedelta(hours=1)).strftime("%Y-%m-%dT%H:00:00Z"),
                                "version": version},
                "s3Uris": uris}},
        }
        self.enqueue(msg)
        return msg

    def enqueue(self, msg: dict) -> None:
        self.seq += 1
        (self.out / "queue" / f"{self.seq:06d}.json").write_text(json.dumps(msg))


def generate(out_dir: str | Path, days: int = 10, seed: int = 7,
             start: date | None = None) -> dict:
    """Write a synthetic delivery history. Returns a summary dict."""
    rng = random.Random(seed)
    out = Path(out_dir)
    start = start or (datetime.now(timezone.utc).date() - timedelta(days=days))
    world = _build_world(rng, start, days)
    w = _Writer(out)
    schema = PERFORMANCE.delivered_schema()

    truth: dict[tuple, tuple[int, dict]] = {}  # key -> (version, row)

    def apply_truth(rows: list[dict]) -> None:
        for r in rows:
            k = _key(r)
            v = r["streamBatch.version"]
            if k not in truth or truth[k][0] < v:
                truth[k] = (v, r)

    base_version = 1_760_000_000_000
    hours = [datetime.combine(start, datetime.min.time(), timezone.utc) + timedelta(hours=h)
             for h in range(days * 24)]
    delivered_hours: list[tuple[datetime, dict]] = []  # (utc_hour, {key: row}) for restatements
    stats = {"objects": 0, "notifications": 0, "duplicates": 0, "restatements": 0,
             "tombstones": 0, "out_of_order": 0}

    def rows_for_hour(utc_hour: datetime, version: int) -> list[dict]:
        rows = []
        for g in world.ad_groups:
            adv = g["adv"]
            local = utc_hour.astimezone(ZoneInfo(adv["tz"]))
            is_dsp = adv["product"] == DSP
            for _ in range(2):
                row = {
                    "streamSubscription.id": f"sub-{adv['id'].lower()}-perf",
                    "streamDataset.id": PERFORMANCE.dataset_id,
                    "streamBatch.version": version,
                    "date.value": local.date().isoformat(),
                    "hour.value": local.hour,
                    "timeZone.value": adv["tz"],
                    "advertiserAccount.id": adv["id"],
                    "adProduct.value": adv["product"],
                    "budgetCurrency.value": adv["currency"],
                    "campaign.id": g["campaign"],
                    "flight.id": _flight_for(g["flights"], local.date()),
                    "adGroup.id": g["ad_group"],
                    "ad.id": rng.choice(g["ads"]),
                    "adGroupTarget.id": rng.choice(g["targets"]),
                    "supplySource.name": rng.choice(SUPPLY) if is_dsp else None,
                    "deviceType.value": rng.choice(DEVICES) if is_dsp else None,
                    "advertiserAccountAlternateDspAdvertiserId.value":
                        f"dsp-{adv['id'].lower()}" if is_dsp else None,
                    **(_metrics(rng) if is_dsp else _metrics_sp(rng)),
                }
                rows.append(row)
        # collapse accidental duplicates of the same key within one batch
        return list({_key(r): r for r in rows}.values())

    def deliver(utc_hour: datetime, version: int, rows: list[dict], split: bool = False) -> list[str]:
        if split and len(rows) > 1:
            half = len(rows) // 2
            uris = [w.write_object(PERFORMANCE.dataset_id, utc_hour, version, rows[:half], schema),
                    w.write_object(PERFORMANCE.dataset_id, utc_hour, version, rows[half:], schema)]
            w.notify(PERFORMANCE.dataset_id, utc_hour, version, uris[:1])
            w.notify(PERFORMANCE.dataset_id, utc_hour, version, uris[1:])
            stats["notifications"] += 2
        else:
            uris = [w.write_object(PERFORMANCE.dataset_id, utc_hour, version, rows, schema)]
            msg = w.notify(PERFORMANCE.dataset_id, utc_hour, version, uris)
            stats["notifications"] += 1
            if rng.random() < 0.05:  # at-least-once: same notification again
                w.enqueue(msg)
                stats["duplicates"] += 1
        stats["objects"] += len(uris)
        apply_truth(rows)
        return uris

    def restate(utc_hour: datetime, rows: dict, version: int) -> list[dict]:
        """Restate a few rows: new metrics, one tombstone, one mutable-dimension change."""
        keys = rng.sample(list(rows), k=min(6, len(rows)))
        out = []
        for i, k in enumerate(keys):
            old = rows[k]
            if i == 0:  # plain delete
                out.append({**old, "streamBatch.version": version, **_tombstone()})
                stats["tombstones"] += 1
            elif i == 1 and old["adProduct.value"] == DSP:  # mutable dimension change: delete old key, create new key
                out.append({**old, "streamBatch.version": version, **_tombstone()})
                new_dev = next(d for d in DEVICES if d != old["deviceType.value"])
                moved = {**old, "streamBatch.version": version, "deviceType.value": new_dev}
                if _key(moved) not in rows:
                    out.append(moved)
                stats["tombstones"] += 1
            else:  # late conversions / cost corrections
                m = dict(old)
                m["streamBatch.version"] = version
                m["metric.purchases"] = (old["metric.purchases"] or 0) + rng.randint(0, 2)
                m["metric.totalCost"] = round((old["metric.totalCost"] or 0) * rng.uniform(0.97, 1.03), 4)
                out.append(m)
        stats["restatements"] += 1
        return out

    for i, h in enumerate(hours):
        version = base_version + i * 3_600_000
        rows = rows_for_hour(h, version)
        delivered_hours.append((h, {_key(r): r for r in rows}))

        if i == 30:
            # Out of order: a restatement (higher version) arrives *before* the original batch.
            later = version + 50 * 3_600_000
            fixed = restate(h, {_key(r): r for r in rows}, later)
            deliver(h, later, fixed)
            deliver(h, version, rows)
            stats["out_of_order"] += 1
            continue

        deliver(h, version, rows, split=(i % 17 == 0))

        # Restate hours from 3 days ago (late attribution), as Stream does inside its window.
        if i >= 72 and i % 6 == 0:
            old_h, old_rows = delivered_hours[i - 72]
            current = _live(truth, old_rows)
            if current:
                deliver(old_h, version + 1, restate(old_h, current, version + 1))

    # One deep restatement near the start of the window (e.g. a 15-day-old correction / backfill).
    old_h, old_rows = delivered_hours[5]
    current = _live(truth, old_rows)
    v_last = base_version + len(hours) * 3_600_000 + 1
    deliver(old_h, v_last, restate(old_h, current, v_last))

    # ---- metadata (entity) deliveries ----------------------------------------------------
    ent_schema = pa.schema([
        pa.field("entityType", pa.string()), pa.field("entityId", pa.string()),
        pa.field("advertiserId", pa.string()), pa.field("parentId", pa.string()),
        pa.field("version", pa.int64()), pa.field("payload", pa.string()),
    ])
    api_state = {k: dict(v) for k, v in world.entities.items()}
    changed = rng.sample(sorted(world.entities), k=len(world.entities) // 3)
    ev_version = base_version + 1
    ent_events = []
    for (etype, eid) in changed:
        p = dict(api_state[(etype, eid)])
        for edit in range(rng.choice([1, 1, 2])):
            ev_version += 7_000
            if etype in ("campaign", "ad_group"):
                p["name"] = p["name"] + (" (edited)" if edit == 0 else "")
                if rng.random() < 0.3:
                    p["deliveryStatus" if "deliveryStatus" in p else "state"] = "PAUSED"
                if p.get("budget", {}).get("budgetType") == "DAILY" and rng.random() < 0.5:
                    p["budget"] = {**p["budget"], "budget": p["budget"]["budget"] + 20.0}
            elif etype == "flight":
                p["budget"] = {**p["budget"], "amount": p["budget"]["amount"] + 1000}
            else:
                p["state"] = rng.choice(["ENABLED", "PAUSED"])
            ent_events.append((etype, eid, p["advertiserId"], _parent(etype, p), ev_version, dict(p)))
        api_state[(etype, eid)] = p
    # deliver entity events per ad product dataset, a couple of them out of order
    for product, dataset in ENTITY_DATASETS.items():
        events = sorted((e for e in ent_events if e[5]["adProduct"] == product), key=lambda e: e[4])
        if len(events) > 3:
            events[1], events[2] = events[2], events[1]
        for chunk_start in range(0, len(events), 5):
            chunk = events[chunk_start:chunk_start + 5]
            v = max(e[4] for e in chunk)
            rows = [{"entityType": e[0], "entityId": e[1], "advertiserId": e[2], "parentId": e[3],
                     "version": e[4], "payload": json.dumps(e[5], sort_keys=True)} for e in chunk]
            h = hours[min(len(hours) - 1, chunk_start)]
            uri = w.write_object(dataset, h, v, rows, ent_schema)
            w.notify(dataset, h, v, [uri])
            stats["objects"] += 1
            stats["notifications"] += 1

    # ---- API state and truth -------------------------------------------------------------
    (out / "api").mkdir(parents=True, exist_ok=True)
    (out / "api" / "advertisers.json").write_text(json.dumps(ADVERTISERS, indent=1))
    (out / "api" / "entities.json").write_text(json.dumps(
        [{"entityType": t, "entityId": i, "payload": p} for (t, i), p in sorted(api_state.items())],
        indent=1))
    (out / "truth").mkdir(parents=True, exist_ok=True)
    truth_rows = [r for _, r in truth.values()]
    pq.write_table(pa.Table.from_pylist(truth_rows, schema=schema), out / "truth" / "performance.parquet")
    (out / "truth" / "entities_streamed.json").write_text(json.dumps(sorted({f"{e[0]}:{e[1]}" for e in ent_events})))
    stats["performance_keys"] = len(truth_rows)
    stats["live_rows"] = sum(1 for r in truth_rows if r["metric.impressions"] is not None)
    stats["entities"] = len(world.entities)
    stats["entities_streamed"] = len({(e[0], e[1]) for e in ent_events})
    (out / "truth" / "summary.json").write_text(json.dumps(stats, indent=1))
    return stats


def _live(truth: dict, keys) -> dict:
    """Current, non-deleted rows for the given keys (restatements only touch live rows)."""
    return {k: truth[k][1] for k in keys
            if k in truth and truth[k][1]["metric.impressions"] is not None}


def _parent(etype: str, p: dict) -> str | None:
    return {"campaign": None, "flight": p.get("campaignId"), "ad_group": p.get("campaignId"),
            "target": p.get("adGroupId")}[etype]
