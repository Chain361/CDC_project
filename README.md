# Subscription CDC Pipeline

**Status:** finished. The pipeline works from Postgres to the tables for Support, Product and Finance, both locally and on three AWS servers.
A change takes about 1 to 7 minutes to appear in them.

CDC (change data capture) copies every insert, update and delete from a database as an event.
This project uses it to turn a subscription company's live database into tables that teams can trust.

## Goal

Move changes from one Postgres database into a lakehouse (tables stored as files on S3),
no more than 10 minutes behind, and prove the results are correct.

## Demo

One customer, from Postgres to the three teams' answers. This is a recording of `demo.py` on the AWS servers.
Only the waiting is shortened: the real run took 10 minutes.

![Recorded run of demo.py](demo.svg)

## MVP

Three source tables: `customers`, `subscriptions`, `plans`.

| Team | Question | Answered by |
|---|---|---|
| Support | What are this customer's details, plan and status now? | `customers_current`, `subscriptions_current`, `plans_current` |
| Product | How do subscriptions move between trial, active, upgraded, downgraded and canceled? | `fact_subscription_lifecycle` |
| Finance | What is MRR, and what changed it this month? | `fact_subscription_lifecycle` (`mrr_delta` column) |

`fact_subscription_lifecycle` has one row per step in the life of a subscription:

| Event type | When | MRR change |
|---|---|---|
| `opening_balance` | The subscription already existed when CDC started | Its MRR at that moment |
| `trial_started` | A trial starts | 0 |
| `trial_expired` | A trial ends without a payment | 0 |
| `activated` | First payment, also after an expired trial | + its MRR |
| `upgraded`, `downgraded` | A paying subscription moves to a plan with a higher or lower **monthly** price | The difference |
| `past_due`, `payment_recovered` | A payment fails, or arrives after all | 0 |
| `canceled` | The subscription is canceled, or deleted while it was still live | − its MRR |
| `reactivated` | It returns after a cancellation | + its MRR |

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

### Results

Measured on the AWS servers on 14 December 2026. All five passed.

| # | Result | Proven by |
|---|---|---|
| 1 | MRR was 29,083.33 in both Gold and Postgres, and the status and MRR of every subscription matched | `check_gold.py` |
| 2 | Everything matched again by itself 4 to 8 minutes after restarting the Database, Kafka, the Worker, and all three together. Bronze held every event exactly once | `check_restarts.py` |
| 3 | Rebuilding from 12,722 raw events gave the same 7,666 Gold rows. Rebuilding Silver also gave the same tables | `check_gold.py`, `check_silver.py` |
| 4 | Rows deleted in Postgres were gone from Silver, and all 1,806 remaining rows matched | `check_silver.py` |
| 5 | 14 test changes took 41 to 393 seconds to appear, 232 on average | `check_gold.py delay` |

Not tested: deploying everything again from zero, and running across the end of a month.

## Out of scope

- **Teams:** Growth and Data Science.
- **Data:** invoices, payments, refunds, so no billed or collected revenue.
- **Features:** machine learning, Reverse ETL (sending data back to business tools), and versioned customer or plan tables (SCD2).
- **Infrastructure:** MySQL, Spark, Airflow, Schema Registry, backup servers, 24/7 running.

## Design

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

| Server | Runs | Size |
|---|---|---|
| Database | Postgres | `t3.small` (2 GB) |
| Kafka | Kafka | `t3.small` (2 GB) |
| Worker | Kafka Connect, dbt, data generator | `t3.medium` (4 GB) |

### Environments

Every change goes the same way: **change locally, test, then deploy.**

| | `dev` | `prod` |
|---|---|---|
| Postgres, Kafka, Kafka Connect | Docker on this computer | Three EC2 servers |
| S3 bucket and Glue database | Its own (`cdc_dev`) | Its own (`cdc_prod`) |
| AWS access | Temporary Learner Lab keys | `LabRole` on the servers, no keys |

### Infrastructure as code

Everything on AWS is described in CloudFormation templates, so it can be rebuilt with one command per template.

| Template | Creates | State |
|---|---|---|
| `infra/storage.yml` | S3 bucket and Glue database. Used once for `dev`, once for `prod` | Both deployed |
| `infra/servers.yml` | Three EC2 servers, their network rules, the Postgres password and the disk alarm. `prod` only | Deployed |

Storage is separate, so deleting the servers does not touch the S3 data.

Each server runs `infra/server.sh` on its first start. The script installs Docker, copies the project files from the
`prod` bucket and starts that server's one service. `docker-compose.prod.yml` holds the few settings that differ from `dev`.

### Decisions

| Decision | Why | Downside we accept |
|---|---|---|
| AWS Learner Lab, $50 budget | It is what we have | Runs only during lab sessions. Spending the whole budget deletes everything |
| Three servers, about $25 for two months | Like a real company: the pipeline cannot slow down the database | More setup. One copy of each service, so if one stops, the pipeline waits |
| Postgres on EC2, not RDS | RDS keeps charging after a session ends | We manage the database ourselves |
| CloudFormation | Built into AWS, nothing to install, no state file to look after | Works only on AWS |
| Debezium reads the Postgres log | Catches every change, including deletes, without scanning tables | Can send the same event twice |
| Kafka keeps all events | They can be replayed | Disk use grows over time |
| One Bronze table holding each event as text | A new source column can never break loading | Silver has to unpack the text |
| Iceberg tables on S3 | Cheap storage that supports updates and deletes | Small files need regular cleanup |
| Athena and dbt for SQL | Pay per query, and tests are built in | Updates arrive in batches, not instantly |
| `cron` starts dbt | One job needs only a timer | No dashboard for failed runs |
| dbt reads all of Bronze on every run | Late and replayed events need no special care | Fine up to a few million events, then it must read only new ones |
| Order changes by log position (LSN), not `updated_at` | Two updates can share the same timestamp | None that matters here |
| Safe-to-repeat merges for Silver | Handles Debezium's duplicate events | Slightly more SQL |
| Gold is built again from the full history on every run | Late and replayed events cannot leave a wrong total | Same limit as reading all of Bronze |

## Build order

- [x] **1. Local source:** tables, data generator, Postgres, Debezium, Kafka.
- [x] **2. Local to S3:** `dev` storage, Iceberg sink, Bronze holds every event exactly once.
- [x] **3. Servers:** `prod` storage and three servers. Same checks passed, also after restarting each server and all three together.
- [x] **4. Silver:** current tables for Support, updated every 5 minutes. They match Postgres exactly, also after deletes, replayed events and a full rebuild.
- [x] **5. Gold:** lifecycle and MRR for Product and Finance, updated every 5 minutes. The total and every subscription match Postgres exactly, also after replayed events and a full rebuild.
- [x] **6. Proof:** all five "done when" checks passed on the AWS servers, and the demo is recorded.

## Silver: what Support uses

Three Iceberg tables hold every row that exists in Postgres now: `customers_current`, `subscriptions_current` and `plans_current`.
A row deleted in Postgres is removed from them. Their last column, `kafka_offset`, says which Bronze event the row comes from.

Example: one customer's details, plan and status. Run it in Athena (use `cdc_dev` for local data):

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

| Column | Meaning |
|---|---|
| `subscription_id`, `event_number` | Which subscription, and which step in its life: 1, 2, 3 |
| `customer_id` | The customer |
| `event_type` | One of the types listed under MVP |
| `changed_at` | When Postgres saved the change, in UTC. For `opening_balance`: when CDC started |
| `from_status`, `to_status` | Status before and after. `deleted` means the row was deleted in Postgres while still live |
| `from_plan_id`, `to_plan_id` | Plan before and after |
| `mrr_delta`, `mrr` | The change in MRR, and the MRR after it. In whole currency units, not cents |

The examples use `cdc_prod`. Use `cdc_dev` for local data.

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

Good to know:

- **In the month CDC starts, `opening_balance` is part of the change.** It is existing business, not growth.
- **One update can give two rows.** If a plan change and a failed payment arrive together, the first row holds the
  MRR change and the second is `past_due` with 0.
- **Some plan changes give no row:** moving to a plan with the same monthly price, or changing plan without paying
  (trial, expired or canceled). They do not change the status or the MRR.
- **Deleting a subscription that already ended gives no row.** Its history stays in the table.
- **Round only the total.** An annual price divided by 12 is not always a whole cent, so each row keeps 10 decimals.

## Run it on AWS

The same containers, connector files and checks as `dev`, on three servers. While running they cost about **$0.10 an hour**.
Their disks and the stored password cost about **$3.30 a month**, even when the servers are stopped.

Run the PowerShell commands from this folder. First set these, once in every new PowerShell window:

```powershell
$env:AWS_DEFAULT_REGION = "us-east-1"
$bucket = "subscription-cdc-prod-$(aws sts get-caller-identity --query Account --output text)"
$ids = -split (aws cloudformation describe-stacks --stack-name cdc-servers --query "Stacks[0].Outputs[?OutputKey=='InstanceIds'].OutputValue" --output text)
```

The last line shows an error until the servers exist.

### Stop and start

**Stop** all three together when you finish. The data stays on the disks:

```powershell
aws ec2 stop-instances --instance-ids $ids
```

**Start** them again. The pipeline continues by itself in a few minutes:

```powershell
aws ec2 start-instances --instance-ids $ids
```

The lab also stops the servers when a session ends, and **starts them again with the next session**. Stop them if you do not need them.

### Deploy

1. Create the storage:

   ```powershell
   aws cloudformation deploy --stack-name cdc-storage-prod --template-file infra/storage.yml --parameter-overrides Env=prod
   ```

2. Copy the project files to the bucket, where the servers get them:

   ```powershell
   aws s3 sync . "s3://$bucket/deploy/" --exclude ".*" --exclude "__pycache__/*"
   ```

3. Create the servers (about 2 minutes), then run the `$ids = ...` line above again:

   ```powershell
   aws cloudformation deploy --stack-name cdc-servers --template-file infra/servers.yml
   ```

4. Open a terminal on the Worker: in the AWS console go to EC2, Instances, `cdc-worker`, **Connect**, **Session Manager**.
   Run the rest there. These lines wait until the pipeline is up (about 5 minutes after step 3):

   ```bash
   sudo -i
   cd /opt/cdc
   cloud-init status --wait
   docker compose up -d --wait connect
   ```

   If `cloud-init` shows `error`, read `/var/log/cloud-init-output.log` on that server.

5. Create some existing customers, then turn on CDC and the Iceberg sink. This is the same as steps 2 to 4 of the local setup:

   ```bash
   docker compose run --rm generator --events 60
   curl -X PUT -H "Content-Type: application/json" --data @connector.json http://localhost:8083/connectors/subscriptions/config
   curl -X PUT -H "Content-Type: application/json" --data @iceberg-sink.json http://localhost:8083/connectors/iceberg-sink/config
   ```

6. Run the checks:

   ```bash
   python3.11 check.py
   CDC_ENV=prod python3.11 check_bronze.py
   CDC_ENV=prod python3.11 check_silver.py
   CDC_ENV=prod python3.11 check_gold.py
   CDC_ENV=prod python3.11 check_gold.py delay
   ```

   The last one measures how long a change takes to reach Silver and Gold.

   The restart check runs on your own computer, because it stops and starts the servers (about 45 minutes).
   Run nothing else on the servers meanwhile:

   ```powershell
   python check_restarts.py
   ```

   `python demo.py` also runs on your own computer (about 10 minutes). It shows the demo live.

7. Optional: get an email when a disk is over 75% full. Use your own address, then click the link in the email AWS sends:

   ```powershell
   $topic = aws cloudformation describe-stacks --stack-name cdc-servers --query "Stacks[0].Outputs[?OutputKey=='Alerts'].OutputValue" --output text
   aws sns subscribe --topic-arn $topic --protocol email --notification-endpoint YOUR_EMAIL
   ```

### Change something

Test it locally first. Then repeat deploy step 2, and run this in a terminal on each server the change affects.
It fetches the files and restarts the service only if its settings changed:

```bash
sudo bash /opt/cdc/infra/server.sh
```

After changing a connector file, also repeat its `curl` line from deploy step 5.

### Delete

This deletes the servers **and everything in Postgres and Kafka**. The S3 data stays:

```powershell
aws cloudformation delete-stack --stack-name cdc-servers
```

Before you deploy the servers again, run `DROP TABLE cdc_prod.raw_events` in Athena. A new Kafka numbers its events from 0 again.
After deploy step 5, run `docker compose run --rm dbt build --full-refresh` on the Worker, so Silver and Gold forget the old data too.

To delete the S3 data too, empty the bucket and then delete its stack. This cannot be undone:

```powershell
aws s3 rm "s3://$bucket" --recursive
aws cloudformation delete-stack --stack-name cdc-storage-prod
```

### Good to know about the servers

- **Nobody can connect to them from outside.** Postgres and Kafka accept only the Worker, and nothing can connect to the Worker.
- **Never change `Image` in `infra/servers.yml` on running servers.** AWS would replace them, with their data.
- **Stop all three together.** If only the Worker is off, Postgres keeps its unread change log and its disk can fill.
- **Failed connectors restart by themselves.** Debezium gives up if only the Database restarts, so the Worker checks every
  minute and restarts a connector that has failed. Locally there is no such check: run `docker compose restart connect`.
- **Silver and Gold update themselves.** The Worker runs dbt every 5 minutes. To see the results of the runs, use
  `journalctl -t dbt` on the Worker. A failed run changes nothing for good: the next one catches up.
- **A subscription test can fail for one run.** The three source tables travel in separate Kafka topics, so a subscription
  can reach Bronze a moment before its customer or plan. The next run fixes it.
- **Deleted customers stay in the raw events.** Kafka and Bronze keep every old event, including names and emails.
  The data here is made up. With real customers, you would also need a way to erase those.
- **The Postgres password is random.** AWS Secrets Manager makes it, and each server keeps a copy that only `root` can read.
- **Traffic between the servers is not encrypted.** It stays on the private AWS network, and all data is made up.

## Run it locally

You need Docker Desktop, Python 3.11 or newer, the AWS CLI, and your Learner Lab keys in `.aws\credentials`
as the `default` profile. Run these from this folder, in this order.

Create the `dev` storage (only once):

```powershell
aws cloudformation deploy --region us-east-1 --stack-name cdc-storage-dev --template-file infra/storage.yml --parameter-overrides Env=dev
```

1. Start Postgres, Kafka and Kafka Connect:

   ```powershell
   docker compose up -d --wait
   ```

2. Create some existing customers and subscriptions. CDC is not on yet, so these later become `opening_balance`:

   ```powershell
   docker compose run --rm generator --events 60
   ```

3. Turn on CDC by registering the Debezium connector. It first copies the existing rows (the snapshot), then follows every change:

   ```powershell
   curl.exe -X PUT -H "Content-Type: application/json" --data "@connector.json" http://localhost:8083/connectors/subscriptions/config
   ```

4. Start writing to S3 by registering the Iceberg sink. It saves every minute to the Bronze table `cdc_dev.raw_events`:

   ```powershell
   curl.exe -X PUT -H "Content-Type: application/json" --data "@iceberg-sink.json" http://localhost:8083/connectors/iceberg-sink/config
   ```

5. Check Kafka (about a minute). This waits for the snapshot, tries to edit a plan price, crashes Kafka Connect
   while the generator is running, then rebuilds the tables from Kafka and compares them with Postgres:

   ```powershell
   python check.py
   ```

6. Check Bronze (about 3 minutes). This crashes Kafka Connect while the sink is saving, then makes sure Bronze holds
   every Kafka event exactly once, and that tables rebuilt from Bronze match Postgres:

   ```powershell
   python check_bronze.py
   ```

7. Build Silver and Gold and run the dbt tests (about a minute). Locally there is no schedule, so run this after every
   change you want to see:

   ```powershell
   docker compose run --rm dbt build
   ```

8. Check Silver (about 9 minutes). This changes and deletes rows, sends old events again, and rebuilds Silver from Bronze.
   Silver must match Postgres exactly each time:

   ```powershell
   python check_silver.py
   ```

9. Check Gold (about 10 minutes). This makes changes, including ones the generator never makes, sends old events again and
   rebuilds everything from Bronze. The MRR total and every subscription must match Postgres. Nothing else may change
   Postgres while it runs:

   ```powershell
   python check_gold.py
   ```

Other useful commands:

| To do this | Run |
|---|---|
| Make changes until you press Ctrl+C | `docker compose run --rm generator --events 0 --rate 2 --seed 7` |
| See raw events | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic cdc.public.subscriptions --from-beginning --max-messages 5` |
| Stop, keeping the data | `docker compose stop` |
| Build Silver and Gold again from all of Bronze | `docker compose run --rm dbt build --full-refresh` |
| Load new Learner Lab keys | `docker compose restart connect` |
| Delete everything and start again | `docker compose down -v`, then run `DROP TABLE cdc_dev.raw_events` in Athena. After the new setup, run `docker compose run --rm dbt build --full-refresh` |

### Good to know

- **Lab keys expire when the session ends.** The sink then stops saving. Replace the keys and restart Kafka Connect;
  it continues from where it stopped, because Kafka still holds the events.
- **Reset local data, Bronze, Silver and Gold together.** A new Kafka numbers its events from 0 again, so old Bronze rows would look like repeats.
- **Bronze still contains Debezium's duplicates.** "Exactly once" means one Bronze row per Kafka event. Debezium can put
  the same change in Kafka twice, and the `changes` table removes those.
- **Wait for the first snapshot.** After step 3, make no changes until its position is saved (about 10 seconds).
  If Kafka Connect crashes before that, Debezium takes a second snapshot and skips the changes in between.
  `check.py` waits for this; after that point, a crash only causes duplicates.
- **Customer deletes never remove live MRR.** The generator only deletes customers with no trial, active or past-due
  subscription. It deletes their old subscriptions first, because Postgres refuses to delete a customer who still has any.
  If someone deletes a live subscription by hand, Gold records it as `canceled`, so its MRR is taken off.
- **A plan's billing period is locked too**, because changing it would also change MRR.
- **Prices are whole cents** (`price_cents`), so sums are exact.
- **While Kafka Connect is stopped, Postgres keeps the unread changes on disk.** Do not leave the generator running for days with Connect off.
- **The password in `docker-compose.yml` is for local development only.** The ports are only reachable from this computer.
