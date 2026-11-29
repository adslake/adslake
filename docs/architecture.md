# Architecture (AWS, serverless)

Everything runs in the customer's AWS account (BYOC). The same Python library (`adslake`) is used
locally, in Lambda and in Glue; only the catalog and storage adapters change.

```
                    ┌──────────────── customer AWS account ─────────────────────────────┐
 Amazon Marketing   │                                                                    │
 Stream v2 ────────▶│ S3 destination bucket (+ SQS queue the subscription requires)      │
                    │                               │                                    │
                    │  Glue job: ingest (scheduled every 15 min, max concurrency 1)      │
                    │   1. list new objects in the bucket, skip ones in the ledger       │
                    │   2. merge everything that arrived, one commit per table           │
                    │   3. write ledger, move merged objects to archive/                 │
                    │   4. metadata gaps ──▶ Amazon Ads API ──▶ ads_metadata             │
                    │                               │                                    │
                    │  Daily                        │                                    │
                    │   - Lambda  account discovery + subscription reconcile             │
                    │   - Glue    compaction / expire snapshots                          │
                    │                               ▼                                    │
                    │  S3 + Glue Data Catalog (Iceberg) ◀── Athena / DuckDB / Spark      │
                    └────────────────────────────────────────────────────────────────────┘
```

## Why this shape
- **One Glue job, one schedule.** Every 15 minutes the job merges all deliveries that arrived since the
  last run: hourly updates, restatements and the 70-day backfill after subscribing go through the same
  path. Fewer moving parts than splitting small and large batches across Lambda and Glue.
- **No overlapping runs.** Max concurrency 1; a run always finishes, and a scheduled start that finds
  it still running is rejected; the next tick tries again.
- **The bucket is the work queue.** Merged objects move to `archive/` (deleted later by a lifecycle
  rule), so whatever is left outside it is pending. One listing per run finds all the work; the SQS
  notifications Stream sends are not needed.
- **Safe to repeat.** Objects are archived only after the data and the ledger are committed, so a
  failed run leaves them in place for the next one; re-merging an object is a no-op.
- **Partition-level copy-on-write.** A run touches few (dataset × event date) partitions; only those
  are rewritten.
- **Known-ids lookup.** The gap check runs once per run against `ads_metadata`; no cache cluster is
  needed in the customer's account.
- **Glue Data Catalog + S3 first.** Athena reads the tables directly. S3 Tables (managed
  compaction) can come later behind the same catalog interface.
- **Lambda only for light API work** (discovery, subscriptions), where Glue start-up time is wasted.

## Data stays the customer's
Tables live in the customer's S3 Tables bucket and remain readable with any Iceberg engine without
AdsLake. Optional SSE-KMS uses the customer's own key.
