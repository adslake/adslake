"""Iceberg tables and the merge.

Merge rules for ``ads_analytic`` (Stream v2 semantics):

- the record key is every dimension column (see ``schema``), stored as ``dimensions_key``;
  the highest ``meta_version`` wins;
- arrival order is ignored, so an older version arriving late changes nothing;
- a row with every metric null is a delete; it is kept as a tombstone (``is_deleted``) so that a
  late older version cannot resurrect it;
- rows not mentioned by a delivery are left untouched (restatements are partial).

The merge is copy-on-write per touched partition (dataset x date): read the partition, combine
with incoming rows, keep the winner per key, overwrite the partition.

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
    ANALYTIC_TABLE,
    INGEST_FILES_SCHEMA,
    METADATA_HISTORY_SCHEMA,
    METADATA_HISTORY_TABLE,
    METADATA_KEY,
    METADATA_SCHEMA,
    METADATA_TABLE,
    PARTITION_COLUMNS,
    PERFORMANCE,
    VERSION_COLUMN,
    analytic_schema,
    dimension_columns,
    is_metric,
    to_column,
)

NS = "adslake"


def now() -> datetime:
    return datetime.now(timezone.utc)


def _arrow(rel) -> pa.Table:
    t = rel.arrow()
    return t.read_all() if hasattr(t, "read_all") else t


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

    def analytic(self):
        cols = pa.schema([pa.field(f.column, f.type) for f in PERFORMANCE.fields])
        return self.table(ANALYTIC_TABLE, analytic_schema(cols), PARTITION_COLUMNS)

    def metadata(self):
        return self.table(METADATA_TABLE, METADATA_SCHEMA)

    def metadata_history(self):
        return self.table(METADATA_HISTORY_TABLE, METADATA_HISTORY_SCHEMA, ("doc_type",))

    def ingest_files(self):
        return self.table("ingest_files", INGEST_FILES_SCHEMA, ("dataset_id",))

    # ---- ledger ---------------------------------------------------------------------------
    def merged_uris(self) -> set[str]:
        t = self.ingest_files().scan(selected_fields=("uri",)).to_arrow()
        return set(t.column("uri").to_pylist())

    def record_files(self, rows: list[dict]) -> None:
        if rows:
            self.ingest_files().append(pa.Table.from_pylist(rows, schema=INGEST_FILES_SCHEMA))

    # ---- analytic merge ------------------------------------------------------------------
    def merge_analytic(self, incoming: pa.Table, platform: str = "amazon_ads") -> dict:
        """Merge delivered rows (delivered column names + ``meta_source_uri``). Returns counters."""
        if incoming.num_rows == 0:
            return {"rows_in": 0, "partitions": 0, "written": 0, "columns_added": []}
        table = self.analytic()

        inc = incoming.rename_columns([to_column(c) for c in incoming.column_names])
        n = inc.num_rows
        if "platform" not in inc.column_names:
            inc = inc.append_column("platform", pa.array([platform] * n, pa.string()))
        metrics = [c for c in inc.column_names if is_metric(c)]
        inc = inc.append_column("is_deleted", reduce(pc.and_, [pc.is_null(inc[c]) for c in metrics]))
        inc = inc.append_column("received_at", pa.array([now()] * n, pa.timestamp("us", tz="UTC")))

        # new delivered columns become table columns (dimensions unless metric_/meta_)
        known = set(table.schema().column_names)
        new = [f for f in inc.schema if f.name not in known]
        if new:
            with table.update_schema() as upd:
                upd.union_by_name(pa.schema([f.with_nullable(True) for f in new]))
            table = self.analytic()
        target = table.schema().as_arrow()
        for f in target:
            if f.name not in inc.column_names and f.name != "dimensions_key":
                inc = inc.append_column(f.name, pa.nulls(n, f.type))

        # dimensions_key: MD5 over non-null "name=value" pairs, sorted by name
        dims = dimension_columns(inc.column_names)
        parts_sql = ", ".join(f"'{c}=' || cast(\"{c}\" as varchar)" for c in dims)
        inc = _arrow(duckdb.sql(f"select md5(concat_ws(chr(31), {parts_sql})) as dimensions_key, * from inc"))
        inc = inc.select(target.names).cast(target)

        parts = duckdb.sql(f"select distinct {', '.join(PARTITION_COLUMNS)} from inc").fetchall()
        flt = reduce(Or, [reduce(And, [EqualTo(c, v) for c, v in zip(PARTITION_COLUMNS, p)])
                          for p in parts], AlwaysFalse())
        existing = table.scan(row_filter=flt).to_arrow().cast(target)

        cols = ", ".join(f'"{c}"' for c in target.names)
        merged = _arrow(duckdb.sql(f"""
            with allrows as (
                select {cols}, 1 as _existing from existing
                union all
                select {cols}, 0 as _existing from inc
            )
            select {cols}, _existing from allrows
            qualify row_number() over (
                partition by dimensions_key order by "{VERSION_COLUMN}" desc, _existing desc) = 1
        """))
        changed = merged.num_rows - pc.sum(merged["_existing"]).as_py()
        merged = merged.drop_columns(["_existing"]).cast(target)
        if changed:
            table.overwrite(merged, overwrite_filter=flt)
        return {"rows_in": n, "partitions": len(parts), "written": int(changed),
                "columns_added": [f.name for f in new]}

    # ---- metadata merge ------------------------------------------------------------------
    def merge_metadata(self, docs: list[dict], source: str, source_uri: str | None = None,
                       platform: str = "amazon_ads", primary: str = "stream") -> int:
        """Merge document versions.

        ``docs``: dicts with doc_type, doc_id, advertiser_id, parent_id, version, payload (dict or
        JSON string). ``source`` is where they came from: the platform's ``primary`` source fills
        ``payload``, "api" fills ``payload_api``. Returns rows changed.
        """
        if not docs:
            return 0
        ts = now()
        hist = pa.Table.from_pylist([{
            "platform": platform, "doc_type": d["doc_type"], "doc_id": d["doc_id"],
            "advertiser_id": d["advertiser_id"], "source": source, "version": d["version"],
            "payload": d["payload"] if isinstance(d["payload"], str) else json.dumps(d["payload"], sort_keys=True),
            "meta_source_uri": source_uri, "received_at": ts,
        } for d in docs], schema=METADATA_HISTORY_SCHEMA)

        history = self.metadata_history()
        seen = history.scan(selected_fields=("platform", "doc_type", "doc_id", "source", "version")).to_arrow()
        new_hist = _arrow(duckdb.sql("""
            select h.* from hist h
            anti join seen s using (platform, doc_type, doc_id, source, version)
            qualify row_number() over (partition by platform, doc_type, doc_id, source, version) = 1
        """)).cast(METADATA_HISTORY_SCHEMA)
        if new_hist.num_rows:
            history.append(new_hist)

        meta = self.metadata()
        current = meta.scan().to_arrow().cast(METADATA_SCHEMA)
        latest = _arrow(duckdb.sql("""
            select * from new_hist
            qualify row_number() over (partition by platform, doc_type, doc_id order by version desc) = 1
        """))
        parents = {(d["doc_type"], d["doc_id"]): d.get("parent_id") for d in docs}
        cur = {(r["platform"], r["doc_type"], r["doc_id"]): r for r in current.to_pylist()}
        is_primary = source == primary
        out = []
        for r in latest.to_pylist():
            k = (r["platform"], r["doc_type"], r["doc_id"])
            row = dict(cur.get(k) or {
                "platform": k[0], "doc_type": k[1], "doc_id": k[2], "advertiser_id": r["advertiser_id"],
                "parent_id": parents.get(k[1:]), "payload": None, "payload_source": None,
                "payload_version": None, "payload_api": None, "payload_api_version": None,
                "received_at": None})
            if is_primary:
                if row["payload_version"] is not None and row["payload_version"] >= r["version"]:
                    continue  # stale or duplicate version
                row["payload"], row["payload_source"], row["payload_version"] = r["payload"], source, r["version"]
            else:
                if row["payload_api_version"] is not None and row["payload_api_version"] >= r["version"]:
                    continue
                row["payload_api"], row["payload_api_version"] = r["payload"], r["version"]
            row["parent_id"] = row["parent_id"] or parents.get(k[1:])
            row["received_at"] = ts
            out.append(row)
        if out:
            meta.upsert(pa.Table.from_pylist(out, schema=METADATA_SCHEMA), join_cols=METADATA_KEY)
        return len(out)

    # ---- query ---------------------------------------------------------------------------
    def duck(self) -> duckdb.DuckDBPyConnection:
        """A DuckDB connection with the Iceberg tables and report views registered."""
        from .views import register_views
        con = duckdb.connect()
        con.register("ads_analytic", self.analytic().scan().to_arrow())
        con.register("ads_metadata", self.metadata().scan().to_arrow())
        con.register("ads_metadata_history", self.metadata_history().scan().to_arrow())
        con.register("ingest_files", self.ingest_files().scan().to_arrow())
        register_views(con)
        # Keep a reference: relations from ``lake.duck().sql(...)`` need the connection alive
        # (DuckDB 1.x closes it as soon as the temporary is collected).
        self._con = con
        return con
