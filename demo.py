"""Follows one customer from Postgres to the answers for Support, Product and Finance, on the AWS servers.

Run on your own computer: python demo.py   (about 10 minutes; needs the servers running and valid AWS keys)
"""
import os
import time

os.environ["CDC_ENV"] = "prod"
from check_bronze import athena  # noqa: E402 (it reads CDC_ENV)
from check_restarts import DATABASE, PSQL, run  # noqa: E402

GOLD = "cdc_prod.fact_subscription_lifecycle"
POSTGRES_MRR = """SELECT round(sum(p.price_cents / CASE p.billing_period WHEN 'annual' THEN 1200.0 ELSE 100.0 END), 2)
    FROM subscriptions s JOIN plans p USING (plan_id) WHERE s.status IN ('active', 'past_due')"""


def say(text=""):
    print(text, flush=True)


def postgres(sql):
    worked, out = run(DATABASE, f"{PSQL} <<'END'\n{sql};\nEND")
    assert worked, out
    return out


def show(rows):
    table = [list(rows[0]), *(list(row.values()) for row in rows)]
    widths = [max(len(line[i]) for line in table) for i in range(len(table[0]))]
    for line in table:
        say("    " + "  ".join(cell.ljust(width) for cell, width in zip(line, widths)).rstrip())


def wait_for(sql, rows):
    """Wait until a query returns this many rows. Only the scheduled dbt run can make that happen."""
    started = time.time()
    while len(athena(sql)) != rows:
        assert time.time() - started < 900, "the change did not arrive within 15 minutes"
        time.sleep(15)
    say(f"... {time.time() - started:.0f} seconds later, updated by the 5-minute schedule")


def compare_mrr():
    say(f"    Gold:      {athena(f'SELECT cast(sum(mrr_delta) AS decimal(18, 2)) AS mrr FROM {GOLD}')[0]['mrr']}")
    say(f"    Postgres:  {postgres(POSTGRES_MRR)}")


def main():
    say("SUBSCRIPTION CDC PIPELINE: one customer, from the database to the answers")
    say("\n1. MRR before we start")
    compare_mrr()

    say("\n2. In Postgres: Ana signs up, starts a Basic trial, pays, moves to Pro, and misses a payment")
    customer = postgres("INSERT INTO customers (name, email, country) VALUES ('Ana Demo', 'ana@example.com', 'FR') RETURNING customer_id")
    plan = "(SELECT min(plan_id) FROM plans WHERE name = '{}' AND billing_period = 'monthly')"
    postgres(f"INSERT INTO subscriptions (customer_id, plan_id, status) VALUES ({customer}, {plan.format('Basic')}, 'trial')")
    for change in ("status = 'active'", f"plan_id = {plan.format('Pro')}", "status = 'past_due'"):
        postgres(f"UPDATE subscriptions SET {change}, updated_at = now() WHERE customer_id = {customer}")
    steps = f"SELECT * FROM {GOLD} WHERE customer_id = {customer}"
    wait_for(steps, 4)

    say("\n3. Support: what are this customer's details, plan and status now?")
    support = f"""SELECT c.name, c.email, p.name AS plan, p.billing_period, s.status FROM cdc_prod.customers_current c
        JOIN cdc_prod.subscriptions_current s ON s.customer_id = c.customer_id
        JOIN cdc_prod.plans_current p ON p.plan_id = s.plan_id WHERE c.customer_id = {customer}"""
    show(athena(support))

    say("\n4. Product: how did the subscription move?")
    movement = f"""SELECT event_number AS step, event_type, coalesce(from_status, '-') AS from_status, to_status,
        cast(mrr_delta AS decimal(18, 2)) AS mrr_change FROM {GOLD} WHERE customer_id = {customer} ORDER BY event_number"""
    show(athena(movement))

    say("\n5. Finance: what is MRR now? Ana added 30.00, and the late payment changed nothing")
    compare_mrr()

    say("\n6. In Postgres: Ana cancels, then her customer row is deleted")
    postgres(f"UPDATE subscriptions SET status = 'canceled', updated_at = now() WHERE customer_id = {customer}")
    postgres(f"DELETE FROM subscriptions WHERE customer_id = {customer}; DELETE FROM customers WHERE customer_id = {customer}")
    wait_for(steps, 5)

    say(f"\n7. Support finds {len(athena(support))} rows. Product still sees the history")
    show(athena(movement))
    say("\n8. Finance: MRR is back where it started")
    compare_mrr()


if __name__ == "__main__":
    main()
