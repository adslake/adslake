"""Metadata bootstrap from the Ads API.

Stream entity feeds only carry changes saved after subscribing, so an entity that never changes
never arrives. Two complementary fixes:

- ``full``: on subscribe, list every entity of the advertiser through the API once;
- ``gaps``: find ids that performance references but the entity table lacks, fetch only those.

``AdsApi`` is the seam: ``FakeAdsApi`` serves the generator's API snapshot; a real client calls
the Amazon Ads API (DSP and Sponsored Products v3 endpoints) with the customer's refresh token and
stamps ``advertiserId`` and ``adProduct`` on every payload. Sponsored Products keywords and
product/auto targets are both stored as ``target`` entities.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Protocol

from .lake import Lake, now


class AdsApi(Protocol):
    def list_entities(self, advertiser_id: str, entity_type: str) -> list[dict]: ...

    def get_entities(self, entity_type: str, ids: list[str]) -> list[dict]: ...


PARENT_FIELD = {"campaign": None, "flight": "campaignId", "ad_group": "campaignId", "target": "adGroupId"}


class FakeAdsApi:
    def __init__(self, api_dir: str | Path):
        rows = json.loads((Path(api_dir) / "entities.json").read_text())
        self.by_key = {(r["entityType"], r["entityId"]): r["payload"] for r in rows}
        self.calls = 0

    def list_entities(self, advertiser_id: str, entity_type: str) -> list[dict]:
        self.calls += 1
        return [p for (t, _), p in self.by_key.items()
                if t == entity_type and p["advertiserId"] == advertiser_id]

    def get_entities(self, entity_type: str, ids: list[str]) -> list[dict]:
        self.calls += 1
        return [self.by_key[(entity_type, i)] for i in ids if (entity_type, i) in self.by_key]


ID_FIELD = {"campaign": "campaignId", "flight": "flightId", "ad_group": "adGroupId", "target": "targetId"}


def _entity_id(entity_type: str, payload: dict) -> str:
    if entity_type == "target" and "targetId" not in payload:
        return payload["keywordId"]  # Sponsored Products keyword
    return payload[ID_FIELD[entity_type]]


def _events(entity_type: str, payloads: list[dict]) -> list[dict]:
    version = int(now().timestamp() * 1000)
    pf = PARENT_FIELD[entity_type]
    return [{"entity_type": entity_type, "entity_id": _entity_id(entity_type, p),
             "advertiser_id": p["advertiserId"], "parent_id": p.get(pf) if pf else None,
             "version": version, "payload": p} for p in payloads]


def bootstrap_full(lake: Lake, api: AdsApi, advertiser_ids: list[str]) -> int:
    n = 0
    for adv in advertiser_ids:
        for et in ID_FIELD:
            n += lake.merge_entities(_events(et, api.list_entities(adv, et)), source="api")
    return n


def bootstrap_gaps(lake: Lake, api: AdsApi) -> dict:
    missing = lake.duck().sql("select entity_type, entity_id from missing_metadata").fetchall()
    by_type: dict[str, list[str]] = {}
    for et, eid in missing:
        by_type.setdefault(et, []).append(eid)
    fetched = 0
    for et, ids in by_type.items():
        fetched += lake.merge_entities(_events(et, api.get_entities(et, sorted(ids))), source="api")
    return {"missing": len(missing), "fetched": fetched}
