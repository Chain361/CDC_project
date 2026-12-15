"""Proves that the Silver tables match Postgres exactly: after deletes, replayed old events and a full rebuild.

Run: python check_silver.py   (needs the pipeline running and valid AWS keys)
"""
import json
import sys

import check
import check_bronze


def dbt_build(*args):
    result = check.compose("run", "--rm", "-T", "dbt", "build", *args, check=False)
    if result.returncode:
        sys.exit(f"dbt build failed:\n{result.stdout[-3000:]}\n{result.stderr[-1000:]}")


def read_silver():
    """Every row of the three Silver tables, by (table, primary key)."""
    rows = {}
    for table in check.TABLES:
        for row in check_bronze.athena(f"SELECT * FROM {check_bronze.DATABASE}.{table}_current"):
            key = table, int(row[table[:-1] + "_id"])
            assert key not in rows, f"{key} is in Silver twice"
            rows[key] = check.normalize({k: v.replace(" UTC", "Z") if k.endswith("_at") else v for k, v in row.items()})
    return rows


def compare_with_postgres(silver):
    # Athena returns numbers as text. kafka_offset exists only in Silver.
    expected = {key: {k: v if k.endswith("_at") else str(v) for k, v in row.items()}
                for key, row in check.read_postgres().items()}
    found = {key: {k: v for k, v in row.items() if k != "kafka_offset"} for key, row in silver.items()}
    problems = [f"{key}: Silver has {found.get(key)}, Postgres has {expected.get(key)}"
                for key in found.keys() | expected.keys() if found.get(key) != expected.get(key)]
    if problems:
        sys.exit(f"FAILED, {len(problems)} differences:\n" + "\n".join(problems[:10]))


def old_events(events):
    """The events that would do the most harm if an old one could win, as (table, primary key, event)."""
    history = {}
    for table, pk, event in sorted(events, key=lambda e: e[2]["source"]["lsn"]):
        history.setdefault((table, pk), []).append(event)
    chosen = []
    for table in check.TABLES:
        rows = [(pk, h) for (t, pk), h in history.items() if t == table]
        # Everything before the delete of the last deleted row, which could bring it back.
        pk, deleted = max(((pk, h) for pk, h in rows if h[-1]["op"] == "d"), key=lambda r: r[1][-1]["source"]["lsn"])
        chosen += [(table, pk, e) for e in deleted if e["op"] != "d"]
        # The first version of a row that still exists, which could undo its later changes.
        chosen += [(table, pk, h[0]) for pk, h in rows if h[-1]["op"] == "u"][:1]
    return chosen


def replay(events):
    """Put old events in Kafka again, at new offsets."""
    lines = [json.dumps({table[:-1] + "_id": pk}) + "\t" + json.dumps(event) for table, pk, event in events]
    check.tool("kafka", "bash", "-c", 'printf "%s\\n" "$@" | /opt/kafka/bin/kafka-console-producer.sh '
               "--bootstrap-server kafka:9092 --topic cdc.public.$0 --property parse.key=true",
               events[0][0], *lines)


def main():
    check.wait_until_ready()

    # 1. Build Silver, then change and delete rows it already holds.
    check_bronze.wait_for_bronze()
    dbt_build()
    before = read_silver()
    check.compose("run", "--rm", "-T", "generator", "--events", "300", "--rate", "50")
    check.sql("INSERT INTO plans (name, billing_period, price_cents) VALUES ('check', 'monthly', 1)")
    check.sql("UPDATE plans SET name = 'check renamed' WHERE name = 'check'")
    check.sql("DELETE FROM plans WHERE name = 'check renamed'")
    bronze = list(check_bronze.as_events(check_bronze.wait_for_bronze()))
    dbt_build()
    silver = read_silver()
    compare_with_postgres(silver)
    added, deleted = len(silver.keys() - before.keys()), len(before.keys() - silver.keys())
    changed = sum(before[key] != silver[key] for key in before.keys() & silver.keys())
    assert added and deleted and changed, "Silver had nothing to add, change or delete, so nothing was proven"
    print(f"OK  {len(silver)} Silver rows match Postgres exactly, after {added} added, {changed} changed, {deleted} deleted")

    # 2. Old events arrive again. Nothing may change, not even which event a row comes from.
    old = old_events(bronze)
    for table in check.TABLES:
        replay([e for e in old if e[0] == table])
    events = len(check_bronze.wait_for_bronze())
    assert events == len(bronze) + len(old), "the replayed events did not arrive"
    dbt_build()
    assert read_silver() == silver, "replayed old events changed Silver"
    print(f"OK  {len(old)} old events replayed, Silver did not change")

    # 3. Throw Silver away and build it again from Bronze.
    dbt_build("--full-refresh")
    assert read_silver() == silver, "the full rebuild gave different tables"
    print(f"OK  full rebuild from {events} Bronze events gives the same tables")
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
