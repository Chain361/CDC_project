"""Proves that stopping and starting any AWS server loses nothing and repeats nothing, from Postgres to Gold.

Run on your own computer: python check_restarts.py   (about 45 minutes; needs the servers running and valid AWS keys)

For the Database, Kafka, the Worker and then all three together: changes are being made, the server stops and starts,
and nobody helps. The scheduled dbt run must bring Bronze, Silver and Gold level with Postgres by itself.
"""
import json
import time

from check_bronze import aws

DATABASE, KAFKA, WORKER = aws("cloudformation", "describe-stacks", "--stack-name", "cdc-servers", "--query",
                              "Stacks[0].Outputs[?OutputKey=='InstanceIds'].OutputValue").split()

# New customers whose subscriptions start, get paid, change plan, end and get deleted, for about 4 minutes.
# It runs inside Postgres, so it continues while Kafka or the Worker is off.
CHANGES = """DO $$ DECLARE c int; s int; BEGIN
FOR i IN 1..480 LOOP
    INSERT INTO customers (name, email, country) VALUES ('restart check', 'restart@example.com', 'FR') RETURNING customer_id INTO c;
    INSERT INTO subscriptions (customer_id, plan_id, status) SELECT c, min(plan_id), 'trial' FROM plans RETURNING subscription_id INTO s;
    COMMIT;
    UPDATE subscriptions SET status = 'active' WHERE subscription_id = s; COMMIT;
    IF i % 2 = 0 THEN UPDATE subscriptions SET plan_id = (SELECT max(plan_id) FROM plans) WHERE subscription_id = s; COMMIT; END IF;
    IF i % 3 = 0 THEN UPDATE subscriptions SET status = 'canceled' WHERE subscription_id = s; COMMIT; END IF;
    IF i % 6 = 0 THEN DELETE FROM subscriptions WHERE subscription_id = s; DELETE FROM customers WHERE customer_id = c; COMMIT; END IF;
    PERFORM pg_sleep(0.5);
END LOOP; END $$"""
PSQL = "docker compose exec -T postgres psql -U postgres -d app -qAt"

# Nothing here starts dbt, so it passes only after the scheduled run has caught up.
COMPARE = """CDC_ENV=prod python3.11 -c '
import check, check_bronze, check_silver, check_gold
check.wait_until_ready()
events = len(check_bronze.wait_for_bronze())
silver = check_silver.read_silver()
check_silver.compare_with_postgres(silver)
subscriptions, mrr = check_gold.compare_with_postgres(check_gold.read_gold())
print(f"{events} events once each in Bronze, {len(silver)} Silver rows and {subscriptions} subscriptions match, MRR {mrr:.2f}")
'"""


def run(server, command):
    """Run a command in the project folder of a server. Returns (worked, output)."""
    deadline = time.time() + 600
    while aws("ssm", "describe-instance-information", "--filters", f"Key=InstanceIds,Values={server}",
              "--query", "InstanceInformationList[0].PingStatus") != "Online":
        assert time.time() < deadline, f"{server} cannot be reached"
        time.sleep(5)
    sent = aws("ssm", "send-command", "--instance-ids", server, "--document-name", "AWS-RunShellScript",
               "--parameters", json.dumps({"commands": ["cd /opt/cdc", command]}), "--query", "Command.CommandId")
    while True:
        time.sleep(3)
        found = json.loads(aws("ssm", "list-command-invocations", "--command-id", sent, "--details", "--query",
                               "to_string(CommandInvocations[0].[Status,CommandPlugins[0].Output])"))
        if found and found[0] not in ("Pending", "InProgress", "Delayed"):
            return found[0] == "Success", (found[1] or "").strip()


def count_customers():
    worked, out = run(DATABASE, f'{PSQL} -c "SELECT count(*) FROM customers"')
    assert worked, out
    return int(out)


def restart(name, servers):
    worked, out = run(DATABASE, f"cat > /tmp/changes.sql <<'END'\n{CHANGES}\nEND\n"
                                f"setsid nohup {PSQL} < /tmp/changes.sql > /tmp/changes.log 2>&1 &")
    assert worked, out
    time.sleep(20)
    aws("ec2", "stop-instances", "--instance-ids", *servers)
    aws("ec2", "wait", "instance-stopped", "--instance-ids", *servers)
    made = ""
    if DATABASE not in servers:
        before = count_customers()
        time.sleep(30)
        added = count_customers() - before
        assert added > 0, "no changes happened while the server was off, so nothing was proven"
        made = f", with at least {added} customers added while it was off"
    aws("ec2", "start-instances", "--instance-ids", *servers)
    aws("ec2", "wait", "instance-running", "--instance-ids", *servers)
    started = time.time()
    print(f"    {name} stopped and started again{made}", flush=True)

    # Comparing needs a quiet Postgres, so let the changes finish. A stopped Database has ended them already.
    while run(DATABASE, f"{PSQL} -c \"SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'DO %'\"") != (True, "0"):
        assert time.time() - started < 1800, f"{name}: Postgres is not back, or the changes never ended"
        time.sleep(10)
    while True:
        worked, out = run(WORKER, COMPARE)
        if worked:
            break
        assert time.time() - started < 1800, f"{name}: still different 30 minutes after the start:\n{out}"
        time.sleep(20)
    print(f"OK  {name}: level again without help, {(time.time() - started) / 60:.0f} minutes after the start.\n    {out}", flush=True)


def main():
    restart("Database", [DATABASE])
    restart("Kafka", [KAFKA])
    restart("Worker", [WORKER])
    restart("All three servers", [DATABASE, KAFKA, WORKER])
    worked, out = run(DATABASE, f"""{PSQL} -c "DELETE FROM subscriptions WHERE customer_id IN
        (SELECT customer_id FROM customers WHERE name = 'restart check')" -c "DELETE FROM customers WHERE name = 'restart check'" """)
    assert worked, out
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
