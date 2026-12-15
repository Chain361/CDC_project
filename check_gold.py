"""Proves that fact_subscription_lifecycle matches Postgres: the MRR total, every subscription, and the steps in between.

Run: python check_gold.py          (needs the pipeline running and valid AWS keys; nothing else may change Postgres)
     python check_gold.py delay    (measures how long a change takes to reach Silver and Gold; needs the scheduled dbt run)
"""
import ast
import collections
import sys
import time
from decimal import Decimal

import check
import check_bronze
import check_silver

GOLD = check_bronze.DATABASE + ".fact_subscription_lifecycle"
# The MRR rules in README.md, calculated in Postgres. Both sides round each subscription to 10 decimals.
POSTGRES_MRR = """round(CASE WHEN s.status IN ('active', 'past_due')
    THEN p.price_cents / CASE p.billing_period WHEN 'annual' THEN 1200.0 ELSE 100.0 END ELSE 0 END, 10)"""


def read_gold():
    """Every lifecycle row, by (subscription, event number), in that order."""
    rows = {}
    for row in check_bronze.athena(f"SELECT * FROM {GOLD} ORDER BY subscription_id, event_number"):
        key = int(row["subscription_id"]), int(row["event_number"])
        assert key not in rows, f"{key} is in Gold twice"
        rows[key] = row
    return rows


def compare_with_postgres(gold):
    """Compare the total and every subscription. Returns the number of subscriptions and the MRR."""
    total = Decimal(check.sql(f"SELECT sum({POSTGRES_MRR}) FROM subscriptions s JOIN plans p USING (plan_id)").stdout)
    gold_total = Decimal(check_bronze.athena(f"SELECT sum(mrr_delta) AS mrr FROM {GOLD}")[0]["mrr"])
    assert gold_total == total, f"MRR is {gold_total} in Gold and {total} in Postgres"

    expected = {}
    for line in check.sql(f"SELECT subscription_id, status, {POSTGRES_MRR} "
                          "FROM subscriptions s JOIN plans p USING (plan_id)").stdout.splitlines():
        subscription, status, mrr = line.split("|")
        expected[int(subscription)] = status, Decimal(mrr)
    last = {subscription: (row["to_status"], Decimal(row["mrr"])) for (subscription, _), row in gold.items()}
    sums = collections.Counter()
    for (subscription, _), row in gold.items():
        sums[subscription] += Decimal(row["mrr_delta"])
    problems = [f"subscription {s}: Gold has {last.get(s)}, Postgres has {expected.get(s)}"
                for s in last.keys() | expected.keys()
                # One that is gone from Postgres must have ended, with no MRR left.
                if (last[s] not in [(end, 0) for end in ("expired", "canceled", "deleted")]
                    if s in last and s not in expected else last.get(s) != expected[s])]
    problems += [f"subscription {s}: its mrr_delta adds up to {sums[s]}, not {mrr}"
                 for s, (_, mrr) in last.items() if sums[s] != mrr]
    if problems:
        sys.exit(f"FAILED, {len(problems)} differences:\n" + "\n".join(problems[:10]))
    return len(expected), total


def check_generator_steps(made, new_rows):
    """Gold must have as many steps of each type as the generator made."""
    found = collections.Counter(row["event_type"] for row in new_rows)
    expected = {
        "trial_started": made["trial_start"], "trial_expired": made["trial_expire"], "canceled": made["cancel"],
        "past_due": made["past_due"], "payment_recovered": made["payment_recovered"],
        "upgraded": made["upgrade"], "downgraded": made["downgrade"],
        # The generator calls every return "reactivate". Gold does so only after a cancellation.
        "activated": made["trial_convert"] + made["reactivate"] - found["reactivated"],
    }
    found_rest = {name: count for name, count in found.items() if name != "reactivated"}
    assert found_rest == {k: v for k, v in expected.items() if v}, f"Gold has {found_rest}, generator made {expected}"
    return found


def make_hard_cases():
    """Changes the generator never makes. Returns what to clean up, and the subscription with its expected steps."""
    annual, monthly, same_price = check.sql("""INSERT INTO plans (name, billing_period, price_cents) VALUES
        ('gold check', 'annual', 10000), ('gold check', 'monthly', 2000), ('gold check', 'monthly', 2000)
        RETURNING plan_id""").stdout.split()
    customer = check.sql("""INSERT INTO customers (name, email, country)
        VALUES ('gold check', 'gold@example.com', 'FR') RETURNING customer_id""").stdout.strip()
    # The second one stays active, so the totals are compared with a price that 12 does not divide.
    busy, _ = check.sql(f"""INSERT INTO subscriptions (customer_id, plan_id, status) VALUES
        ({customer}, {annual}, 'trial'), ({customer}, {annual}, 'active') RETURNING subscription_id""").stdout.split()
    # One transaction, so every step has the same time and only the log position gives the order.
    check.sql("".join(f"UPDATE subscriptions SET {change} WHERE subscription_id = {busy};" for change in (
        "status = 'expired'", "status = 'active'", f"plan_id = {monthly}", f"plan_id = {same_price}",
        f"plan_id = {annual}, status = 'past_due'", "status = 'active'", "status = 'canceled'",
        f"plan_id = {monthly}, status = 'active'")))
    check.sql(f"DELETE FROM subscriptions WHERE subscription_id = {busy}") # still paying
    check.sql(f"DELETE FROM plans WHERE plan_id IN ({monthly}, {same_price})") # Gold still needs these prices
    cleanup = (f"DELETE FROM subscriptions WHERE customer_id = {customer}; "
               f"DELETE FROM customers WHERE customer_id = {customer}; DELETE FROM plans WHERE plan_id = {annual}")
    return cleanup, int(busy), [
        ("trial_started", "0"), ("trial_expired", "0"), ("activated", "8.3333333333"), ("upgraded", "11.6666666667"),
        ("downgraded", "-11.6666666667"), ("past_due", "0"), ("payment_recovered", "0"), ("canceled", "-8.3333333333"),
        ("reactivated", "20"), ("canceled", "-20"),
    ]


def measure_delay(count=14, every=30):
    """Add a customer with a trial every 30 seconds and see when each one shows up in both Silver and Gold.

    That is longer than one 5-minute cycle of the scheduled run, so it includes the worst moment to make a change.
    """
    added, delays = {}, {}
    while len(delays) < count:
        assert len(added) < count or time.time() - max(added.values()) < 1200, f"only {len(delays)} of {count} arrived"
        if len(added) < count:
            name = f"delay check {len(added)}"
            added[name] = time.time()
            check.sql(f"""WITH c AS (INSERT INTO customers (name, email, country)
                VALUES ('{name}', 'delay@example.com', 'FR') RETURNING customer_id)
                INSERT INTO subscriptions (customer_id, plan_id, status) SELECT customer_id, 1, 'trial' FROM c""")
        for row in check_bronze.athena(f"""SELECT c.name FROM {check_bronze.DATABASE}.customers_current c
                JOIN {GOLD} g ON g.customer_id = c.customer_id WHERE c.name LIKE 'delay check %'"""):
            if row["name"] in added: # not a leftover of an earlier run
                delays.setdefault(row["name"], time.time() - added[row["name"]])
        time.sleep(every)
    customers = "customer_id IN (SELECT customer_id FROM customers WHERE name LIKE 'delay check %')"
    check.sql(f"DELETE FROM subscriptions WHERE {customers}; DELETE FROM customers WHERE {customers}")
    seconds = sorted(delays.values())
    print(f"    {count} changes reached Silver and Gold in {seconds[0]:.0f} to {seconds[-1]:.0f} seconds, "
          f"average {sum(seconds) / count:.0f} (measured in steps of about {every} seconds)")
    assert seconds[-1] < 600, "a change took more than 10 minutes"
    print("OK  every change was visible within 10 minutes")


def main():
    check.wait_until_ready()

    # 1. Build Gold, let the generator make changes, and build it again.
    check_bronze.wait_for_bronze()
    check_silver.dbt_build()
    before = read_gold()
    compare_with_postgres(before)
    out = check.compose("run", "--rm", "-T", "generator", "--events", "300", "--rate", "50").stdout
    made = collections.Counter(ast.literal_eval(out.split("Finished:")[1].strip()))
    check_bronze.wait_for_bronze()
    check_silver.dbt_build()
    gold = read_gold()
    subscriptions, mrr = compare_with_postgres(gold)
    print(f"OK  MRR is {mrr} in Gold and in Postgres")
    print(f"OK  status and MRR of all {subscriptions} subscriptions match Postgres")
    assert before.items() <= gold.items(), "new changes rewrote history"
    found = check_generator_steps(made, [row for key, row in gold.items() if key not in before])
    print(f"OK  {len(gold) - len(before)} new steps, as many of each type as the generator made: {dict(found)}")

    # 2. The cases the generator never makes.
    cleanup, busy, expected = make_hard_cases()
    bronze = list(check_bronze.as_events(check_bronze.wait_for_bronze()))
    check_silver.dbt_build()
    gold = read_gold()
    subscriptions, mrr = compare_with_postgres(gold)
    steps = [(row["event_type"], Decimal(row["mrr_delta"])) for (s, _), row in gold.items() if s == busy]
    assert steps == [(name, Decimal(delta)) for name, delta in expected], f"wrong steps: {steps}"
    print(f"OK  hard cases gave the right {len(steps)} steps. MRR is {mrr} in Gold and in Postgres")

    # 3. Old events arrive again, then everything is rebuilt from Bronze. Nothing may change.
    old = check_silver.old_events(bronze)
    for table in check.TABLES:
        check_silver.replay([e for e in old if e[0] == table])
    events = len(check_bronze.wait_for_bronze())
    assert events == len(bronze) + len(old), "the replayed events did not arrive"
    check_silver.dbt_build()
    assert read_gold() == gold, "replayed old events changed Gold"
    print(f"OK  {len(old)} old events replayed, Gold did not change")
    check_silver.dbt_build("--full-refresh")
    assert read_gold() == gold, "the full rebuild gave a different table"
    print(f"OK  full rebuild from {events} Bronze events gives the same {len(gold)} rows")

    check.sql(cleanup)
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    measure_delay() if sys.argv[1:] == ["delay"] else main()
