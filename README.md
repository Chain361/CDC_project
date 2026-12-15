# Subscription CDC Pipeline

## Goal

Turn a subscription company's live database into tables that teams can trust. Move changes from one Postgres database into a lakehouse,
no more than 10 minutes behind, and prove the results are correct.

## MVP

Three source tables: `customers`, `subscriptions`, `plans`.

| Team    | Question                                                                            | Answered by                                                   |
| ------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| Support | What are this customer's details, plan and status now?                              | `customers_current`, `subscriptions_current`, `plans_current` |
| Product | How do subscriptions move between trial, active, upgraded, downgraded and canceled? | `fact_subscription_lifecycle`                                 |
| Finance | What is MRR, and what changed it this month?                                        | `fact_subscription_lifecycle` (`mrr_delta` column)            |

## Out of scope

- **Teams:** Growth and Data Science.
- **Data:** invoices, payments, refunds, so no billed or collected revenue.
- **Features:** machine learning, Reverse ETL (sending data back to business tools), and versioned customer or plan tables (SCD2).
- **Infrastructure:** MySQL, Spark, Airflow, Schema Registry, backup servers, 24/7 running.

## Data Model

![Data model: Bronze raw events, Silver current tables, Gold lifecycle facts](docs/data-model.drawio.png)

## Bronze: every raw change

One Iceberg table, `raw_events`, holds every event Debezium sent to Kafka, exactly once and never changed.
Silver and Gold are built from it, so they can always be rebuilt from scratch. Its columns:

| Column                            | Meaning                                                                                                                                                         |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kafka_topic`                     | Which Postgres table changed: `cdc.public.customers`, `cdc.public.subscriptions` or `cdc.public.plans`                                                          |
| `kafka_partition`, `kafka_offset` | Where the event is in Kafka. Together they identify one event                                                                                                   |
| `kafka_time`                      | When Kafka received the event. The table is partitioned by its day                                                                                              |
| `event`                           | The whole Debezium event as JSON text: `op` (`c` create, `u` update, `d` delete, `r` snapshot), `before`, `after`, and `source` with `table`, `lsn` and `ts_ms` |

Example: the full history of one subscription, oldest change first. Run it in Athena:

```sql
SELECT kafka_offset,
       json_extract_scalar(event, '$.op') AS op,
       cast(json_extract_scalar(event, '$.source.lsn') AS bigint) AS lsn,
       json_format(json_extract(event, '$.before')) AS before,
       json_format(json_extract(event, '$.after')) AS after
FROM cdc_prod.raw_events
WHERE kafka_topic = 'cdc.public.subscriptions'
  AND coalesce(json_extract_scalar(event, '$.after.subscription_id'),
               json_extract_scalar(event, '$.before.subscription_id')) = '74'
ORDER BY lsn
```

How it is written (the settings are in `iceberg-sink.json`):

1. The Iceberg sink reads the three Kafka topics and saves each event as text, so a new source column can never break loading.
2. It adds the Kafka topic, partition, offset and time to every row, and saves to S3 once a minute.
3. Kafka and the table save together, so a crash while saving neither loses nor repeats an event. `check_bronze.py` proves it.
4. Debezium itself can send the same change twice. Bronze keeps both copies. Silver removes them.

## Silver: what Support uses

Three Iceberg tables hold every row that exists in Postgres now: `customers_current`, `subscriptions_current` and `plans_current`.
A row deleted in Postgres is removed from them. Their last column, `kafka_offset`, says which Bronze event the row comes from.

Example: one customer's details, plan and status. Run it in Athena:

```sql
SELECT c.customer_id, c.name, c.email, c.country,
       p.name AS plan, p.billing_period, s.status, s.updated_at AS last_change
FROM cdc_prod.customers_current c
LEFT JOIN cdc_prod.subscriptions_current s ON s.customer_id = c.customer_id
LEFT JOIN cdc_prod.plans_current p ON p.plan_id = s.plan_id
WHERE c.customer_id = 74
```

How dbt builds them (the SQL is in `dbt/models/`):

1. `changes` reads all of Bronze and keeps every change once, in the order of the Postgres log (LSN).
   So duplicates and replayed old events have no effect. Gold reads this table too.
2. `latest_changes` picks the newest change of every row.
3. Each `*_current` table copies only what is different. If nothing is new, nothing is written.
4. dbt tests that keys are unique and filled in, and that every subscription points to an existing customer and plan.

## Gold: what Product and Finance use

`fact_subscription_lifecycle` holds every step of every subscription. Its columns:

| Column                            | Meaning                                                                                   |
| --------------------------------- | ----------------------------------------------------------------------------------------- |
| `subscription_id`, `event_number` | Which subscription, and which step in its life: 1, 2, 3                                   |
| `customer_id`                     | The customer                                                                              |
| `event_type`                      | One of the types listed under MVP                                                         |
| `changed_at`                      | When Postgres saved the change, in UTC. For `opening_balance`: when CDC started           |
| `from_status`, `to_status`        | Status before and after. `deleted` means the row was deleted in Postgres while still live |
| `from_plan_id`, `to_plan_id`      | Plan before and after                                                                     |
| `mrr_delta`, `mrr`                | The change in MRR, and the MRR after it. In whole currency units, not cents               |

**Product: how do subscriptions move between states this month?**

```sql
SELECT coalesce(from_status, 'new') AS from_status, to_status, event_type, count(*) AS subscriptions
FROM cdc_prod.fact_subscription_lifecycle
WHERE changed_at >= date_trunc('month', current_date)
GROUP BY 1, 2, 3
ORDER BY subscriptions DESC
```

**Finance: what is MRR now?** For MRR at an earlier moment, add `WHERE changed_at < timestamp '2027-01-01'`.

```sql
SELECT cast(sum(mrr_delta) AS decimal(18, 2)) AS mrr
FROM cdc_prod.fact_subscription_lifecycle
```

**Finance: what changed MRR this month?**

```sql
SELECT event_type, count(*) AS steps, cast(sum(mrr_delta) AS decimal(18, 2)) AS mrr_change
FROM cdc_prod.fact_subscription_lifecycle
WHERE changed_at >= date_trunc('month', current_date)
GROUP BY 1
ORDER BY mrr_change DESC
```

## Data quality

- **Every 5 minutes:** dbt tests that IDs are unique and filled in, subscriptions point to real customers and plans, and Gold has valid event types and MRR. A failed test stops bad data reaching Gold.
- **Tricky cases:** dbt unit tests cover duplicates, replayed events and deletes on made-up data.
- **Against Postgres:** the `check*.py` scripts prove Bronze, Silver and Gold match Postgres exactly, even after crashes, restarts and full rebuilds.

## Architecture

```
Three EC2 servers on AWS

 1. Database          2. Kafka           3. Worker
 +------------+       +---------+        +-------------------------------------+
 |  Postgres  |       |  Kafka  |        | Kafka Connect: Debezium (reads)     |
 |            |       |         |        |                Iceberg sink (writes)|
 +------------+       +---------+        | dbt, data generator                 |
                                         +-------------------------------------+

How the data moves

 Generator -> Postgres -> Debezium -> Kafka -> Iceberg sink -> Bronze -> Silver -> Gold
                                                               raw       current   lifecycle
                                                               events    state     and MRR
                                                               \____ S3 + Glue catalog ____/
                                                          dbt runs the SQL in Athena every 5 minutes
```

| Server   | Runs                               | Size               |
| -------- | ---------------------------------- | ------------------ |
| Database | Postgres                           | `t3.small` (2 GB)  |
| Kafka    | Kafka                              | `t3.small` (2 GB)  |
| Worker   | Kafka Connect, dbt, data generator | `t3.medium` (4 GB) |

### Decisions

| Decision                                               | Why                                                              | Downside we accept                                                          |
| ------------------------------------------------------ | ---------------------------------------------------------------- | --------------------------------------------------------------------------- |
| AWS Learner Lab, $50 budget                            | It is what we have                                               | Runs only during lab sessions. Spending the whole budget deletes everything |
| Postgres on EC2, not RDS                               | RDS keeps charging after a session ends                          | We manage the database ourselves                                            |
| CloudFormation                                         | Built into AWS, nothing to install, no state file to look after  | Works only on AWS                                                           |
| Debezium reads the Postgres log                        | Catches every change, including deletes, without scanning tables | Can send the same event twice                                               |
| Kafka keeps all events                                 | They can be replayed                                             | Disk use grows over time                                                    |
| One Bronze table holding each event as text            | A new source column can never break loading                      | Silver has to unpack the text                                               |
| Iceberg tables on S3                                   | Cheap storage that supports updates and deletes                  | Small files need regular cleanup                                            |
| Athena and dbt for SQL                                 | Pay per query, and tests are built in                            | Updates arrive in batches, not instantly                                    |
| `cron` starts dbt                                      | One job needs only a timer                                       | No dashboard for failed runs                                                |
| dbt reads all of Bronze on every run                   | Late and replayed events need no special care                    | Fine up to a few million events, then it must read only new ones            |
| Order changes by log position (LSN), not `updated_at`  | Two updates can share the same timestamp                         | None that matters here                                                      |
| Safe-to-repeat merges for Silver                       | Handles Debezium's duplicate events                              | Slightly more SQL                                                           |
| Gold is built again from the full history on every run | Late and replayed events cannot leave a wrong total              | Same limit as reading all of Bronze                                         |

## Demo

One customer, from Postgres to the three teams' answers. This is a recording of `demo.py` on the AWS servers.
Only the waiting is shortened: the real run took 10 minutes.

![Recorded run of demo.py](demo.svg)

| Event type                      | When                                                                           | MRR change             |
| ------------------------------- | ------------------------------------------------------------------------------ | ---------------------- |
| `opening_balance`               | The subscription already existed when CDC started                              | Its MRR at that moment |
| `trial_started`                 | A trial starts                                                                 | 0                      |
| `trial_expired`                 | A trial ends without a payment                                                 | 0                      |
| `activated`                     | First payment, also after an expired trial                                     | + its MRR              |
| `upgraded`, `downgraded`        | A paying subscription moves to a plan with a higher or lower **monthly** price | The difference         |
| `past_due`, `payment_recovered` | A payment fails, or arrives after all                                          | 0                      |
| `canceled`                      | The subscription is canceled, or deleted while it was still live               | − its MRR              |
| `reactivated`                   | It returns after a cancellation                                                | + its MRR              |

### MRR rules

MRR (monthly recurring revenue) here means **contracted** MRR: what subscriptions should pay per month, not what was billed.

- Monthly plan: full price. Annual plan: price ÷ 12.
- Trial, expired and canceled subscriptions count as 0.
- Past-due subscriptions count until they are canceled.
- One currency. No discounts or seat counts.
- Plan prices are never edited. A new price is a new plan row.
- "This month" goes by the moment Postgres saved the change, in UTC.

### Done when

1. The sum of `mrr_delta` equals MRR calculated directly in Postgres at the same cutoff point.
2. Stopping and restarting any server causes no missing or duplicate results.
3. Replaying all raw events rebuilds the same tables.
4. A row deleted in Postgres is removed from the current tables, or marked deleted.
5. A change in Postgres is visible within 10 minutes while the lab is running.
