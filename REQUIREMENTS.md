# SaaS Subscription CDC Pipeline: Requirements

Portfolio project based on *"Data Engineering System Design: Building a CDC-Based Pipeline from OLTP to a Lakehouse"* (S. Sagi, 2025), scoped down to something one person can build and run locally.

## 1. Goal

Replicate a SaaS billing database (Postgres) into a lakehouse using log-based CDC, then turn the raw change stream into
**current-state tables** and a **subscription lifecycle fact** that produces a correct **MRR (Monthly Recurring Revenue)** trend.
This should work even for changes that a daily batch snapshot would miss.

## 2. Users and the questions they ask

| User | Question the pipeline must answer |
|---|---|
| Finance | What is MRR today, and how did it move each month (new, expansion, contraction, churn)? |
| Growth | How many subscriptions were activated, upgraded, downgraded or canceled per month? |
| Support | What is this customer's current plan and status (≤ 5 min old)? |

Out of scope: Data Science/ML users (feature store, LTV models).

## 3. Non-functional requirements

| ID | Requirement | Target |
|---|---|---|
| NFR-1 | Freshness: a change in Postgres reaches silver and gold | ≤ 5 min (micro-batch trigger: 1 min) |
| NFR-2 | No duplicates, no missing events | Reconciliation checks (§8) pass after any restart |
| NFR-3 | Idempotency: reprocessing any batch does not change the result | Re-running the same batch leaves the tables unchanged |
| NFR-4 | Replayability: silver and gold can be rebuilt from bronze alone | The rebuild demo passes |
| NFR-5 | Historical correctness: every state change is kept, not just the latest | The lifecycle fact has one row per change |
| NFR-6 | Runs on a single Windows 10 laptop | Docker Desktop (WSL2), ≤ 10 GB RAM, one `docker compose up` |

## 4. Source system (OLTP)

Postgres with `wal_level=logical`. Every table uses `REPLICA IDENTITY FULL`, so updates carry a full `before` image. Without it, upgrades and downgrades can't be detected.

| Table | Columns |
|---|---|
| `customers` | `customer_id` PK, `email`, `name`, `country`, `created_at`, `updated_at` |
| `plans` | `plan_id` PK, `name`, `monthly_price` numeric, `created_at` |
| `subscriptions` | `subscription_id` PK, `customer_id` FK, `plan_id` FK, `status` (`trialing`/`active`/`canceled`), `started_at`, `canceled_at`, `updated_at` |

**Data generator** (Python): runs continuously. It creates customers, starts trials, activates them, upgrades or downgrades plans, cancels subscriptions and occasionally deletes a customer.

**Simplifying assumptions (MVP):** all plans are billed monthly, and plan prices never change. SCD2 on plans (stretch goal) removes the second assumption.

## 5. Architecture

```
Postgres (WAL) → Debezium (Kafka Connect) → Kafka → Spark Structured Streaming (micro-batch)
                                                     → Delta Lake: bronze → silver → gold → DuckDB queries
```

| Layer | Choice | Article alternative not used, and why |
|---|---|---|
| Capture | Debezium Postgres connector (`pgoutput`), JSON | Schema Registry/Avro: deferred, see §10 |
| Transport | Kafka, single broker (KRaft), one topic per table, keyed by PK | Multi-broker: not needed for a laptop |
| Processing | PySpark Structured Streaming + `foreachBatch` | Flink: micro-batch is enough (article Q14) |
| Storage | Delta Lake on the local filesystem | Iceberg or S3: same concepts, more setup |
| Query | DuckDB (delta extension) | Trino or a warehouse: overkill |

Ordering: Debezium keys messages by primary key, so all changes to one row land in one Kafka partition, in order. The pipeline relies on that.

## 6. Lakehouse tables

### Bronze: `raw_cdc_events` (append-only, never updated)
`source_table`, `pk`, `op` (`c`/`u`/`d`/`r`), `before` (JSON), `after` (JSON), `lsn`, `event_time` (source `ts_ms`),
`kafka_topic`, `kafka_partition`, `kafka_offset`, `ingested_at`. Partitioned by `source_table`, `date(ingested_at)`.

### Silver: `customers_current`, `plans_current`, `subscriptions_current`
- One row per primary key, matching the source row's current state. Each row also stores the `lsn` it was built from.
- Built with `MERGE INTO`. Within each batch, keep only the highest-`lsn` event per key. Apply it **only if `incoming.lsn > target.lsn`**. This one rule gives idempotency (NFR-3) and protects against out-of-order events.
- `op = d` removes the row from the table (hard delete).

### Gold: `fact_subscription_lifecycle` (one row per state change)
`subscription_event_id` (= `subscription_id` + `lsn`), `subscription_id`, `customer_id`, `plan_id`, `event_type`,
`event_timestamp`, `mrr_delta`.

Derivation rules, applied to `subscriptions` events by comparing `before` with `after`:

| Change | `event_type` | `mrr_delta` |
|---|---|---|
| created (`c`/`r`) with status `trialing` | `trial_started` | 0 |
| created with status `active` | `subscription_activated` | +price |
| `trialing` → `active` | `subscription_activated` | +price |
| `plan_id` changed while `active`, higher price | `upgraded` | new price − old price |
| `plan_id` changed while `active`, lower price | `downgraded` | new price − old price |
| `active` → `canceled` | `canceled` | −old price |
| `trialing` → `canceled` | `canceled` | 0 |
| any other update | no row | none |

### Gold: `agg_mrr_monthly`
Columns: `month`, `new_mrr`, `expansion_mrr`, `contraction_mrr`, `churned_mrr`, `net_mrr_change`, `ending_mrr`. `ending_mrr` is the running total of `net_mrr_change`.

## 7. Functional requirements

| ID | Requirement |
|---|---|
| FR-1 | `docker compose up` starts Postgres, Kafka, Kafka Connect, and the generator. One script registers the Debezium connector. |
| FR-2 | The initial snapshot (`op = r`) and streaming changes both land in bronze. |
| FR-3 | A Spark streaming job writes bronze, with a checkpoint, at-least-once. |
| FR-4 | A Spark streaming job MERGEs bronze into silver using the LSN rule. |
| FR-5 | The gold job builds `fact_subscription_lifecycle` and `agg_mrr_monthly` using the rules in §6. |
| FR-6 | A rebuild command drops silver and gold and rebuilds them from bronze. |
| FR-7 | A `checks.py` script runs the checks in §8 and exits non-zero if any fails. |

## 8. Data quality and reconciliation checks

1. **Uniqueness:** no duplicate PKs in silver, and no duplicate `subscription_event_id` in gold.
2. **Row counts:** silver row count = Postgres row count, per table, once the pipeline has caught up.
3. **MRR reconciliation:** `sum(mrr_delta)` in gold = `sum(monthly_price)` of active subscriptions in Postgres.
4. **LSN order:** no silver row has an `lsn` lower than a bronze event already applied for that key.
5. **Freshness:** `now() − max(event_time)` in bronze is under 5 min while the generator runs.

## 9. Acceptance criteria (the README demos)

| Demo | Pass condition | Article reference |
|---|---|---|
| Kill and restart the Spark job mid-batch | All §8 checks pass, with no duplicates | Q3, Q10 |
| Stop Kafka Connect for 5 minutes, then start it again | It resumes from its stored offset and catches up within NFR-1 | Q3, Q4 |
| `ALTER TABLE customers ADD COLUMN segment text` | The new column appears in bronze and silver (null for old rows), and nothing crashes | Q5 |
| Drop silver and gold, then rebuild | §8 checks pass, and the result matches the pre-drop numbers | Q13 |
| Same-day trial → cancel | The change shows up in the fact table (a daily snapshot would miss it) | Q12 |
| Delta time travel | "MRR as of version N" query works | Q13 |

## 10. Out of scope (interview talking points, not built)

MySQL source, Schema Registry/Avro, Flink, multi-broker Kafka, cloud storage, Kubernetes, ML pipeline, feature store,
reverse ETL, PII tokenization, GDPR erasure, column-level security, dbt, blue/green deploys, autoscaling.

**Stretch goals, in order:** (1) SCD2 `dim_plan` and `dim_customer`, (2) invoices and payments tables, (3) an Airflow DAG for
Delta `OPTIMIZE` (compaction) and nightly checks, (4) Schema Registry with Avro.

## 11. Milestones

1. Source + CDC: Postgres, generator, Debezium, Kafka. Events are visible in Kafka.
2. Bronze ingestion (FR-2, FR-3).
3. Silver MERGE (FR-4) and checks 1, 2 and 4.
4. Gold lifecycle fact and MRR (FR-5) and check 3.
5. Rebuild (FR-6), the demos in §9, and a README with an architecture diagram.
