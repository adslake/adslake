"""Ingest: read notifications, dedupe objects, merge them, acknowledge.

Locally the "queue" is a directory of JSON notification files and the bucket is a directory; in AWS
the same flow reads SQS messages and S3 objects (see ``ObjectStore`` / ``Queue``).

Order of operations matters for crash safety:
1. read all pending notifications;
2. drop objects already in the ledger, and duplicates within this run;
3. merge (one commit per dataset);
4. write ledger rows;
5. acknowledge (delete) the notifications - only after the data is committed.
A crash anywhere before 5 re-delivers the notifications; the ledger and the version rule make the
retry a no-op.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .generator import ENTITY_DATASETS
from .lake import Lake, now
from .schema import PERFORMANCE


@dataclass
class LocalStore:
    """Maps ``s3://<bucket>/<key>`` to ``<root>/<key>``."""

    root: Path

    def read(self, uri: str) -> pa.Table:
        key = uri.split("/", 3)[3]
        return pq.read_table(self.root / key)


@dataclass
class LocalQueue:
    root: Path

    def receive(self) -> list[tuple[Path, dict]]:
        return [(p, json.loads(p.read_text())) for p in sorted(self.root.glob("*.json"))]

    def ack(self, handles: list[Path]) -> None:
        for p in handles:
            p.unlink(missing_ok=True)


def run_ingest(lake: Lake, queue: LocalQueue, store: LocalStore) -> dict:
    messages = queue.receive()
    done = lake.merged_uris()
    todo: dict[str, dict[str, int]] = {}  # dataset -> {uri: batch_version}
    for _, msg in messages:
        ds = msg["streamDataset"]["streamDatasetId"]
        batch = msg["payload"]["batchedS3DataUris"]
        for uri in batch["s3Uris"]:
            if uri not in done:
                todo.setdefault(ds, {})[uri] = batch["streamBatch"]["version"]

    stats = {"notifications": len(messages), "objects": 0, "skipped_objects": 0}
    stats["skipped_objects"] = sum(len(m["payload"]["batchedS3DataUris"]["s3Uris"])
                                   for _, m in messages) - sum(len(v) for v in todo.values())
    ledger = []

    perf = todo.get(PERFORMANCE.dataset_id, {})
    if perf:
        tables = []
        for uri, version in perf.items():
            t = store.read(uri)
            t = t.append_column("source_uri", pa.array([uri] * t.num_rows, pa.string()))
            tables.append(t)
            ledger.append({"uri": uri, "dataset_id": PERFORMANCE.dataset_id,
                           "batch_version": version, "rows": t.num_rows, "ingested_at": now()})
        res = lake.merge_performance(pa.concat_tables(tables, promote_options="permissive"))
        stats["performance"] = res
        stats["objects"] += len(perf)

    changed = 0
    for dataset in ENTITY_DATASETS.values():
        ents = todo.get(dataset, {})
        for uri, version in ents.items():
            rows = store.read(uri).to_pylist()
            changed += lake.merge_entities([{
                "entity_type": r["entityType"], "entity_id": r["entityId"],
                "advertiser_id": r["advertiserId"], "parent_id": r["parentId"],
                "version": r["version"], "payload": r["payload"]} for r in rows],
                source="stream", source_uri=uri)
            ledger.append({"uri": uri, "dataset_id": dataset, "batch_version": version,
                           "rows": len(rows), "ingested_at": now()})
        stats["objects"] += len(ents)
    if any(ds in todo for ds in ENTITY_DATASETS.values()):
        stats["entities_changed"] = changed

    unknown = set(todo) - {PERFORMANCE.dataset_id, *ENTITY_DATASETS.values()}
    if unknown:
        stats["unknown_datasets"] = sorted(unknown)  # left in the queue on purpose

    lake.record_files(ledger)
    queue.ack([p for p, m in messages
               if m["streamDataset"]["streamDatasetId"] not in unknown])
    return stats
