# Architecture (AWS, serverless)

Everything runs in the customer's AWS account (BYOC). The same Python library (`adslake`) is used
locally, in Lambda and in Glue; only the catalog and storage adapters change.

```
                    ┌──────────────── customer AWS account ─────────────────────────────┐
 Amazon Marketing   │                                                                    │
 Stream v2 ────────▶│ S3 destination bucket ──▶ SQS queue                                │
                    │                               │                                    │
                    │  Glue job: ingest (scheduled every 15 min, max concurrency 1)      │
                    │   1. drain SQS, drop seen URIs (ledger)                            │
                    │   2. merge everything that arrived, one commit per table           │
                    │   3. write ledger, ack SQS                                         │
                    │   4. metadata gaps ──▶ Amazon Ads API ──▶ entities                 │
                    │                               │                                    │
                    │  Daily                        │                                    │
                    │   - Lambda  account discovery + subscription reconcile             │
                    │   - Glue    compaction / expire snapshots                          │
                    │                               ▼                                    │
                    │  S3 Tables (Iceberg) ◀── Athena / DuckDB / Spark / Trino           │
                    └────────────────────────────────────────────────────────────────────┘
```

## Why this shape
- **One Glue job, one schedule.** Every 15 minutes the job merges all deliveries that arrived since the
  last run: hourly updates, restatements and the 70-day backfill after subscribing go through the same
  path. Fewer moving parts than splitting small and large batches across Lambda and Glue.
- **No overlapping runs.** Max concurrency 1; if a run is still going, the next one waits for its turn.
- **Safe to repeat.** Notifications are acknowledged only after the data and the ledger are committed,
  so a failed run means re-delivery, never loss; re-merging an object is a no-op.
- **Partition-level copy-on-write.** A run touches few (event date × advertiser) partitions; only those
  are rewritten.
- **Known-ids lookup.** The gap check runs once per run against `entities`; no cache cluster is
  needed in the customer's account.
- **Lambda only for light API work** (discovery, subscriptions), where Glue start-up time is wasted.

## Data stays the customer's
Tables live in the customer's S3 Tables bucket and remain readable with any Iceberg engine without
AdsLake. Optional SSE-KMS uses the customer's own key.
