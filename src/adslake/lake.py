"""Iceberg tables and the merge.

Merge rules (Stream v2 semantics, see docs/stream-v2-semantics.md):

- the record key is the full set of key dimensions; the highest ``streamBatch.version`` wins;
- arrival order is ignored, so an older version arriving late changes nothing;
- a row with every metric null is a delete; it is kept as a tombstone (``is_deleted``) so that a
  late older version cannot resurrect it;
- rows not mentioned by a delivery are left untouched (restatements are partial).

Performance is merged copy-on-write per touched partition (event date x advertiser): read the
partition, combine with incoming rows, keep the winner per key, overwrite the partition. The same
function runs locally, in Lambda (small batches) or in Glue (large backfills).

Idempotency: the ledger (``ingest_files``) skips objects already merged, and the version rule makes
re-merging an object a no-op even if the ledger write was lost after a crash.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import AlwaysFalse, And, EqualTo, Or

from .schema import (
    ENTITIES_SCHEMA,
    ENTITY_HISTORY_SCHEMA,
    INGEST_FILES_SCHEMA,
    PERFORMANCE,
    PerformanceDataset,
    to_column,
)

NS = "adslake"


def now() -> datetime:
    return datetime.now(timezone.utc)


class Lake:
    """Tables in one catalog namespace.

    Locally: ``Lake(root)`` creates a SQLite catalog and a file warehouse under ``root``.
    In AWS: ``Lake(catalog=GlueCatalog(...), namespace="<glue database>")``.
    """

    def __init__(self, root: str | Path | None = None, catalog: Catalog | None = None,
                 namespace: str = NS):
        if catalog is None:
            if root is None:
                raise ValueError("pass a local root or a catalog")
            root = Path(root)
            (root / "warehouse").mkdir(parents=True, exist_ok=True)
            catalog = SqlCatalog(
                "adslake",
                uri=f"sqlite:///{root / 'catalog.db'}",
                warehouse=f"file://{(root / 'warehouse').resolve()}",
            )
        self.catalog = catalog
        self.namespace = namespace
        self.catalog.create_namespace_if_not_exists(namespace)

    # ---- tables ---------------------------------------------------------------------------
    def table(self, name: str, schema: pa.Schema, partition: tuple[str, ...] = ()):
        ident = f"{self.namespace}.{name}"
        try:
            return self.catalog.load_table(ident)
        except NoSuchTableError:
            t = self.catalog.create_table(ident, schema=schema)
            if partition:
                with t.update_spec() as spec:
                    for col in partition:
                        spec.add_identity(col)
            return self.catalog.load_table(ident)

    def performance(self, ds: PerformanceDataset = PERFORMANCE):
        return self.table(ds.dataset_id.replace("-", "_"), ds.table_schema(), ds.partition_columns)

    def entities(self):
        return self.table("entities", ENTITIES_SCHEMA)

    def entity_history(self):
        return self.table("entity_history", ENTITY_HISTORY_SCHEMA, ("entity_type",))

    def ingest_files(self):
        return self.table("ingest_files", INGEST_FILES_SCHEMA, ("dataset_id",))

    # ---- ledger ---------------------------------------------------------------------------
    def merged_uris(self) -> set[str]:
        t = self.ingest_files().scan(selected_fields=("uri",)).to_arrow()
        return set(t.column("uri").to_pylist())

    def record_files(self, rows: list[dict]) -> None:
        if rows:
            self.ingest_files().append(pa.Table.from_pylist(rows, schema=INGEST_FILES_SCHEMA))

    # ---- performance merge ---------------------------------------------------------------
    def merge_performance(self, incoming: pa.Table, ds: PerformanceDataset = PERFORMANCE) -> dict:
        """Merge delivered rows (delivered column names + ``source_uri``). Returns counters."""
        if incoming.num_rows == 0:
            return {"rows_in": 0, "partitions": 0, "written": 0}
        table = self.performance(ds)
        target = ds.table_schema()

        inc = incoming.rename_columns([to_column(c) if c != "source_uri" else c
                                       for c in incoming.column_names])
        null_masks = [pc.is_null(inc[c]) for c in ds.metric_columns]
        is_deleted = reduce(pc.and_, null_masks)
        inc = inc.append_column("is_deleted", is_deleted)
        inc = inc.append_column("merged_at", pa.array([now()] * inc.num_rows, pa.timestamp("us", tz="UTC")))
        inc = inc.select(target.names).cast(target)

        parts = duckdb.sql(
            f"select distinct {', '.join(ds.partition_columns)} from inc"
        ).fetchall()
        flt = reduce(Or, [reduce(And, [EqualTo(c, v) for c, v in zip(ds.partition_columns, p)])
                          for p in parts], AlwaysFalse())
        existing = table.scan(row_filter=flt).to_arrow().cast(target)

        key = ", ".join(f'"{c}"' for c in ds.key_columns)
        ver = ds.version_column
        cols = ", ".join(f'"{c}"' for c in target.names)
        merged = duckdb.sql(f"""
            with allrows as (
                select {cols}, 1 as _existing from existing
                union all
                select {cols}, 0 as _existing from inc
            ),
            ranked as (
                select *, row_number() over (
                    partition by {key}
                    order by "{ver}" desc, _existing desc
                ) as _rn
                from allrows
            )
            select {cols}, _existing from ranked where _rn = 1
        """).arrow()
        if hasattr(merged, "read_all"):
            merged = merged.read_all()
        changed = merged.num_rows - pc.sum(merged["_existing"]).as_py()
        merged = merged.drop_columns(["_existing"]).cast(target)
        if changed:
            table.overwrite(merged, overwrite_filter=flt)
        return {"rows_in": inc.num_rows, "partitions": len(parts), "written": int(changed)}

    # ---- entity merge --------------------------------------------------------------------
    def merge_entities(self, events: list[dict], source: str, source_uri: str | None = None) -> int:
        """Merge entity versions.

        ``events``: dicts with entity_type, entity_id, advertiser_id, parent_id, version, payload
        (dict or JSON string). ``source`` is "stream" or "api". Returns rows changed.
        """
        if not events:
            return 0
        ts = now()
        hist = pa.Table.from_pylist([{
            "entity_type": e["entity_type"], "entity_id": e["entity_id"],
            "advertiser_id": e["advertiser_id"], "source": source, "version": e["version"],
            "payload": e["payload"] if isinstance(e["payload"], str) else json.dumps(e["payload"], sort_keys=True),
            "source_uri": source_uri, "recorded_at": ts,
        } for e in events], schema=ENTITY_HISTORY_SCHEMA)

        history = self.entity_history()
        seen = history.scan(selected_fields=("entity_type", "entity_id", "source", "version")).to_arrow()
        new_hist = duckdb.sql("""
            select h.* from hist h
            anti join seen s using (entity_type, entity_id, source, version)
            qualify row_number() over (partition by entity_type, entity_id, source, version) = 1
        """).arrow()
        if hasattr(new_hist, "read_all"):
            new_hist = new_hist.read_all()
        new_hist = new_hist.cast(ENTITY_HISTORY_SCHEMA)
        if new_hist.num_rows:
            history.append(new_hist)

        ents = self.entities()
        current = ents.scan().to_arrow().cast(ENTITIES_SCHEMA)
        latest = duckdb.sql("""
            select * from new_hist
            qualify row_number() over (partition by entity_type, entity_id order by version desc) = 1
        """).arrow()
        if hasattr(latest, "read_all"):
            latest = latest.read_all()
        parents = {(e["entity_type"], e["entity_id"]): e.get("parent_id") for e in events}
        cur = {(r["entity_type"], r["entity_id"]): r for r in current.to_pylist()}
        out = []
        for r in latest.to_pylist():
            k = (r["entity_type"], r["entity_id"])
            row = dict(cur.get(k) or {
                "entity_type": k[0], "entity_id": k[1], "advertiser_id": r["advertiser_id"],
                "parent_id": parents.get(k), "stream_version": None, "stream_payload": None,
                "api_fetched_at": None, "api_payload": None, "updated_at": None})
            if source == "stream":
                if row["stream_version"] is not None and row["stream_version"] >= r["version"]:
                    continue  # stale or duplicate stream version
                row["stream_version"], row["stream_payload"] = r["version"], r["payload"]
            else:
                row["api_fetched_at"], row["api_payload"] = r["recorded_at"], r["payload"]
            row["parent_id"] = row["parent_id"] or parents.get(k)
            row["updated_at"] = ts
            out.append(row)
        if out:
            ents.upsert(pa.Table.from_pylist(out, schema=ENTITIES_SCHEMA),
                        join_cols=["entity_type", "entity_id"])
        return len(out)

    # ---- query ---------------------------------------------------------------------------
    def duck(self) -> duckdb.DuckDBPyConnection:
        """A DuckDB connection with the Iceberg tables and report views registered."""
        from .views import register_views
        con = duckdb.connect()
        con.register("performance_all", self.performance().scan().to_arrow())
        con.register("entities", self.entities().scan().to_arrow())
        con.register("entity_history", self.entity_history().scan().to_arrow())
        con.register("ingest_files", self.ingest_files().scan().to_arrow())
        register_views(con)
        # Keep a reference: relations from ``lake.duck().sql(...)`` need the connection alive
        # (DuckDB 1.x closes it as soon as the temporary is collected).
        self._con = con
        return con
