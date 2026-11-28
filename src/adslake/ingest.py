"""Ingest: list new delivery objects, merge them, move them to the archive.

The bucket itself is the work queue. Stream v2 also sends an SQS notification for every delivery;
the subscription needs that queue, but we don't read it. After a run, every object outside the
archive prefix is one that has not been merged yet, so a plain listing finds all the work.

Locally the bucket is a directory (``LocalStore``); in AWS an S3 bucket with the same interface.

Order of operations matters for crash safety:
1. list objects outside the archive prefix;
2. drop objects already in the ledger (merged by a run that crashed before archiving them);
3. merge (one commit per dataset);
4. write ledger rows;
5. move all listed objects of known datasets to the archive prefix (a bucket lifecycle rule
   deletes them later).
A crash before 5 leaves the objects in place; the next run skips the merged ones through the
ledger (and the version rule would make re-merging a no-op anyway) and archives them.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .generator import BUCKET, ENTITY_DATASETS
from .lake import Lake, now
from .schema import PERFORMANCE

KNOWN_DATASETS = {PERFORMANCE.dataset_id, *ENTITY_DATASETS.values()}


def parse_key(key: str) -> tuple[str | None, int | None]:
    """Dataset id and batch version from a delivery key (``streamDatasetId=.../streamBatchVersion=...``)."""
    ds = re.search(r"streamDatasetId=([^/]+)", key)
    ver = re.search(r"streamBatchVersion=(\d+)", key)
    return (ds.group(1) if ds else None, int(ver.group(1)) if ver else None)


@dataclass
class LocalStore:
    """A directory standing in for the bucket: ``s3://<bucket>/<key>`` is ``<root>/<key>``."""

    root: Path
    bucket: str = BUCKET
    archive_prefix: str = "archive/"

    def list_pending(self) -> list[str]:
        return sorted(f"s3://{self.bucket}/{p.relative_to(self.root).as_posix()}"
                      for p in self.root.rglob("*.parquet")
                      if not p.relative_to(self.root).as_posix().startswith(self.archive_prefix))

    def _path(self, uri: str) -> Path:
        key = uri.split("/", 3)[3]
        p = self.root / key
        return p if p.exists() else self.root / self.archive_prefix / key

    def read(self, uri: str) -> pa.Table:
        # partitioning=None: don't turn the Hive-style key (streamDatasetId=...) into columns
        return pq.read_table(self._path(uri), partitioning=None)

    def archive(self, uris: list[str]) -> int:
        moved = 0
        for uri in uris:
            key = uri.split("/", 3)[3]
            src, dst = self.root / key, self.root / self.archive_prefix / key
            if src.exists():
                dst.parent.mkdir(parents=True, exist_ok=True)
                src.replace(dst)
                moved += 1
        return moved


def run_ingest(lake: Lake, store) -> dict:
    """``store`` lists, reads and archives delivery objects (``LocalStore`` or an S3 equivalent)."""
    pending = store.list_pending()
    done = lake.merged_uris()
    todo: dict[str, dict[str, int | None]] = {}  # dataset -> {uri: batch_version}
    unknown: set[str] = set()
    archivable = []
    for uri in pending:
        ds, version = parse_key(uri.split("/", 3)[3])
        if ds not in KNOWN_DATASETS:
            unknown.add(ds or "?")  # left in place: a newer AdsLake version will pick it up
            continue
        archivable.append(uri)
        if uri not in done:
            todo.setdefault(ds, {})[uri] = version

    stats: dict = {"listed": len(pending), "objects": 0,
                   "already_merged": len(archivable) - sum(len(v) for v in todo.values())}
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
        stats["performance"] = lake.merge_performance(pa.concat_tables(tables, promote_options="permissive"))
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

    if unknown:
        stats["unknown_datasets"] = sorted(unknown)

    lake.record_files(ledger)
    stats["archived"] = store.archive(archivable)
    return stats
