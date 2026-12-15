### Environments

Every change goes the same way: **change locally, test, then deploy.**

|                                | `dev`                      | `prod`                            |
| ------------------------------ | -------------------------- | --------------------------------- |
| Postgres, Kafka, Kafka Connect | Docker on this computer    | Three EC2 servers                 |
| S3 bucket and Glue database    | Its own (`cdc_dev`)        | Its own (`cdc_prod`)              |
| AWS access                     | Temporary Learner Lab keys | `LabRole` on the servers, no keys |

### Infrastructure as code

Everything on AWS is described in CloudFormation templates, so it can be rebuilt with one command per template.

| Template            | Creates                                                                                       | State         |
| ------------------- | --------------------------------------------------------------------------------------------- | ------------- |
| `infra/storage.yml` | S3 bucket and Glue database. Used once for `dev`, once for `prod`                             | Both deployed |
| `infra/servers.yml` | Three EC2 servers, their network rules, the Postgres password and the disk alarm. `prod` only | Deployed      |

Storage is separate, so deleting the servers does not touch the S3 data.

Each server runs `infra/server.sh` on its first start. The script installs Docker, copies the project files from the
`prod` bucket and starts that server's one service. `docker-compose.prod.yml` holds the few settings that differ from `dev`.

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
