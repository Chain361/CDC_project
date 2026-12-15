"""Proves that Kafka holds every change made in Postgres, even when Kafka Connect crashes.

Run: python check.py   (needs the stack running and the connector registered)
"""
import collections
import json
import pathlib
import subprocess
import sys
import time
import urllib.request
from datetime import datetime

HERE = pathlib.Path(__file__).parent
TABLES = ("customers", "subscriptions", "plans")
CONNECTOR = "http://localhost:8083/connectors/subscriptions/"


def compose(*args, check=True):
    result = subprocess.run(["docker", "compose", *args], cwd=HERE, capture_output=True, encoding="utf-8")
    if check and result.returncode:
        sys.exit(f"docker compose {args[0]} failed:\n{result.stderr}")
    return result


def tool(service, *command, check=True):
    """Run a command in a temporary container, which reaches Postgres and Kafka over the network.

    So the checks work the same on one computer and on the Worker server.
    """
    return compose("run", "--rm", "-T", "--no-deps", "-e", "KAFKA_HEAP_OPTS=-Xmx128m", service, *command, check=check)


def sql(query, check=True):
    return tool("postgres", "psql", "-h", "postgres", "-U", "postgres", "-d", "app",
                   "-v", "ON_ERROR_STOP=1", "-qAtc", query, check=check)


def log_position():
    return int(sql("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn").stdout)


def connector_ready():
    """Running, and the position of the finished first snapshot is saved.

    A crash before that point makes Debezium take a second snapshot and skip the changes in between.
    """
    try:
        status = json.load(urllib.request.urlopen(CONNECTOR + "status", timeout=5))
        offsets = json.load(urllib.request.urlopen(CONNECTOR + "offsets", timeout=5))["offsets"]
    except OSError:
        return False
    return ([t["state"] for t in status["tasks"]] == ["RUNNING"] and bool(offsets)
            and (not offsets[0]["offset"].get("snapshot") or offsets[0]["offset"].get("last_snapshot_record", False)))


def wait_until_ready(seconds=60):
    deadline = time.time() + seconds
    while not connector_ready():
        if time.time() > deadline:
            sys.exit("The connector is not running. Start the stack and register it first (see README.md).")
        time.sleep(2)


def normalize(row):
    """Postgres and Debezium write the same timestamp differently, so parse them before comparing."""
    return {k: datetime.fromisoformat(v.replace("Z", "+00:00")) if k.endswith("_at") else v for k, v in row.items()}


def read_kafka():
    """Every change event in Kafka, as (table, primary key, event)."""
    out = tool("kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092",
               "--include", r"cdc\.public\..*", "--from-beginning", "--timeout-ms", "5000",
               "--property", "print.key=true").stdout
    events = []
    for line in out.splitlines():
        key, value = line.split("\t", 1)
        event = json.loads(value)
        (pk,) = json.loads(key).values()
        events.append((event["source"]["table"], pk, event))
    return events


def read_postgres():
    """Every row of the three tables, by (table, primary key)."""
    rows = {}
    for table in TABLES:
        for line in sql(f"SELECT to_jsonb(t) FROM {table} t").stdout.splitlines():
            row = json.loads(line)
            rows[table, row[table[:-1] + "_id"]] = normalize(row)
    return rows


def find_problems(events):
    """Rebuild the tables from Kafka and compare them with Postgres."""
    problems = []
    # The same row at the same log position is the same change, so duplicates collapse here.
    unique = {(table, pk, e["source"]["lsn"]): e for table, pk, e in events}
    rebuilt = {}
    for (table, pk, _), e in sorted(unique.items(), key=lambda item: item[0][2]):
        # Each change must start from where the previous one ended. A gap means a lost change.
        # A repeated snapshot ("r") has no "before", so the row itself must be unchanged.
        start = e["after"] if e["op"] == "r" and (table, pk) in rebuilt else e["before"]
        if start != rebuilt.get((table, pk)):
            problems.append(f"{table} {pk}: change missing before {e}")
        rebuilt[table, pk] = e["after"]
    rebuilt = {key: normalize(row) for key, row in rebuilt.items() if row}

    actual = read_postgres()
    problems += [f"{key}: Kafka has {rebuilt.get(key)}, Postgres has {actual.get(key)}"
                 for key in rebuilt.keys() | actual.keys() if rebuilt.get(key) != actual.get(key)]
    return problems, unique, len(actual)


def main():
    wait_until_ready()

    # 1. Postgres must refuse a price edit. The temporary plan also gives plans an update and a delete event.
    sql("INSERT INTO plans (name, billing_period, price_cents) VALUES ('check', 'monthly', 1)")
    sql("UPDATE plans SET name = 'check renamed' WHERE name = 'check'")
    edit = sql("UPDATE plans SET price_cents = 2 WHERE name = 'check renamed'", check=False)
    sql("DELETE FROM plans WHERE name = 'check renamed'")
    assert edit.returncode and "plan prices cannot be edited" in edit.stderr, "price edit was NOT rejected"
    print("OK  Postgres rejected a plan price edit")

    # 2. Crash Kafka Connect while the generator is running, then start it again.
    generator = subprocess.Popen(["docker", "compose", "run", "--rm", "-T", "generator", "--events", "400"],
                                 cwd=HERE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(10)
    compose("kill", "connect")
    down_from = log_position()
    print("    Kafka Connect killed, generator still running")
    time.sleep(10)
    down_to = log_position()
    assert generator.poll() is None, "generator stopped before Kafka Connect came back"
    compose("start", "connect")
    print("    Kafka Connect started again")
    assert generator.wait() == 0, "generator failed"

    # 3. Give it time to catch up, then compare.
    deadline = time.time() + 180
    while True:
        events = read_kafka()
        problems, unique, row_count = find_problems(events)
        if not problems or time.time() > deadline:
            break
        time.sleep(3)
    if problems:
        sys.exit(f"FAILED, {len(problems)} differences:\n" + "\n".join(problems[:10]))

    while_down = sum(down_from < lsn <= down_to for _, _, lsn in unique)
    assert while_down, "no changes happened while Kafka Connect was down, so nothing was proven"
    print(f"OK  {while_down} changes made while Kafka Connect was down all arrived")
    print(f"OK  {row_count} rows rebuilt from Kafka match Postgres exactly")
    print(f"    {len(events)} events, {len(events) - len(unique)} duplicates")

    ops = collections.Counter((table, e["op"]) for (table, _, _), e in unique.items())
    for table in TABLES:
        print(f"    {table}: {ops[table, 'r']} snapshot, {ops[table, 'c']} insert, "
              f"{ops[table, 'u']} update, {ops[table, 'd']} delete")
        assert all(ops[table, op] for op in "cud"), f"{table} is missing an event type"
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
