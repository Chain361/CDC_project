"""Proves that Bronze on S3 holds every Kafka event exactly once, even when the sink crashes while saving.

Run: python check_bronze.py   (needs both connectors registered and valid AWS keys)
"""
import csv
import io
import json
import os
import subprocess
import sys
import time

import check

DATABASE = "cdc_" + os.environ.get("CDC_ENV", "dev")
COLUMNS = ("kafka_topic", "kafka_partition", "kafka_offset", "event")


def aws(*args):
    result = subprocess.run(["aws", *args, "--region", "us-east-1", "--output", "text"],
                            capture_output=True, encoding="utf-8")
    if result.returncode:
        sys.exit(f"aws {args[0]} {args[1]} failed:\n{result.stderr}")
    return result.stdout.strip()


def athena(sql):
    """Run a query and return its rows as dicts of text."""
    warehouse = aws("glue", "get-database", "--name", DATABASE, "--query", "Database.LocationUri")
    query = aws("athena", "start-query-execution", "--query-string", sql,
                "--result-configuration", "OutputLocation=" + warehouse.replace("/warehouse/", "/athena-results/"),
                "--query", "QueryExecutionId")
    while True:
        state, output, *reason = aws("athena", "get-query-execution", "--query-execution-id", query, "--query",
                                     "QueryExecution.[Status.State,ResultConfiguration.OutputLocation,"
                                     "Status.StateChangeReason]").split("\t")
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            sys.exit(f"Athena query {state}: {reason}")
        time.sleep(1)
    return list(csv.DictReader(io.StringIO(aws("s3", "cp", output, "-"), newline="")))


def read_bronze():
    """Every row in Bronze."""
    # ponytail: reads the whole table each time; fine for a test-sized Bronze, compare per-day counts if it grows
    return athena(f"SELECT {', '.join(COLUMNS)} FROM {DATABASE}.raw_events")


def kafka_end_offsets():
    """How many events each Kafka topic partition holds."""
    out = check.tool("kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                     "--bootstrap-server", "kafka:9092", "--topic", r"cdc\.public\..*").stdout
    return {(topic, int(partition)): int(end)
            for topic, partition, end in (line.rsplit(":", 2) for line in out.split())}


def find_offset_problems(rows, ends):
    """Each partition must hold offsets 0, 1, 2 ... end-1, with no gap and no repeat."""
    found = {key: [] for key in ends}
    for row in rows:
        found.setdefault((row["kafka_topic"], int(row["kafka_partition"])), []).append(int(row["kafka_offset"]))
    problems = []
    for key, offsets in found.items():
        missing = set(range(ends.get(key, 0))) - set(offsets)
        repeated = len(offsets) - len(set(offsets))
        extra = set(offsets) - set(range(ends.get(key, 0)))
        if missing or repeated or extra:
            problems.append(f"{key}: {len(missing)} missing, {repeated} repeated, {len(extra)} not in Kafka")
    return problems


def as_events(rows):
    """Bronze rows in the shape check.find_problems expects."""
    for row in rows:
        event = json.loads(row["event"])
        table = event["source"]["table"]
        yield table, (event["after"] or event["before"])[table[:-1] + "_id"], event


def self_test():
    """The offset check must notice a lost, a repeated and an unknown event."""
    rows = [{"kafka_topic": "t", "kafka_partition": "0", "kafka_offset": str(n)} for n in range(3)]
    assert not find_offset_problems(rows, {("t", 0): 3})
    assert find_offset_problems(rows[1:], {("t", 0): 3})
    assert find_offset_problems(rows + rows[:1], {("t", 0): 3})
    assert find_offset_problems(rows, {("t", 0): 2})


def crash_while_saving():
    """Kill Kafka Connect the moment the sink starts a save, with the generator running."""
    generator = subprocess.Popen(["docker", "compose", "run", "--rm", "-T", "generator", "--events", "900"],
                                 cwd=check.HERE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    logs = subprocess.Popen(["docker", "compose", "logs", "-f", "--since", "0s", "connect"], cwd=check.HERE,
                            stdout=subprocess.PIPE, encoding="utf-8", errors="replace")
    # The generator runs for over 90 s and the sink saves every 60 s, so a save always happens in between.
    for line in logs.stdout:
        if "START_COMMIT" in line:
            break
    check.compose("kill", "connect")
    logs.kill()
    assert generator.poll() is None, "generator stopped before the crash, so nothing was proven"
    print("    Kafka Connect killed while the sink was saving to S3")
    time.sleep(5)
    check.compose("start", "connect")
    assert generator.wait() == 0, "generator failed"


def wait_for_bronze():
    """Wait until Bronze holds every Kafka event exactly once and matches Postgres. Returns its rows."""
    deadline = time.time() + 420
    while True:
        rows = read_bronze()
        ends = kafka_end_offsets()
        problems = find_offset_problems(rows, ends) or check.find_problems(as_events(rows))[0]
        if not problems:
            return rows
        if time.time() > deadline:
            sys.exit(f"FAILED, {len(problems)} problems:\n" + "\n".join(problems[:10]))
        time.sleep(15)


def main():
    self_test()
    check.wait_until_ready()
    crash_while_saving()
    rows = wait_for_bronze()
    print(f"OK  Bronze holds all {len(rows)} Kafka events, each exactly once")
    print("OK  tables rebuilt from Bronze match Postgres exactly")
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
