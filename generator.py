"""Simulates a subscription company by changing rows in Postgres.

The same --seed on the same starting data makes the same changes.
"""
import argparse
import collections
import os
import random
import time

import psycopg

FIRST = ["Ana", "Ben", "Chloe", "David", "Emma", "Farid", "Grace", "Hugo", "Ines", "Jonas"]
LAST = ["Silva", "Martin", "Nguyen", "Smith", "Garcia", "Kim", "Rossi", "Khan", "Meyer", "Dubois"]
COUNTRIES = ["FR", "DE", "ES", "IT", "GB", "US"]

# name: (how often, statuses it can start from, status it ends in)
STATUS_CHANGES = {
    "trial_convert": (14, ["trial"], "active"),
    "trial_expire": (5, ["trial"], "expired"),
    "past_due": (6, ["active"], "past_due"),
    "payment_recovered": (4, ["past_due"], "active"),
    "cancel": (6, ["active", "past_due"], "canceled"),
    "reactivate": (4, ["expired", "canceled"], "active"),
}
WEIGHTS = {
    "signup": 20, "trial_start": 18, "upgrade": 7, "downgrade": 4, "edit_customer": 8, "delete_customer": 4,
    **{name: change[0] for name, change in STATUS_CHANGES.items()},
}


def run_event(db, rng, event, monthly_price):
    """Make one change. Returns False if no row is in the right state for it."""

    def pick(sql, *params):
        # ponytail: reads every matching id per event; fine for thousands of rows
        rows = db.execute(sql, params).fetchall()
        return rng.choice(rows) if rows else None

    def email():
        return f"user{rng.randrange(10**6)}@example.com"

    if event == "signup":
        name = f"{rng.choice(FIRST)} {rng.choice(LAST)}"
        db.execute("INSERT INTO customers (name, email, country) VALUES (%s, %s, %s)",
                   (name, email(), rng.choice(COUNTRIES)))

    elif event == "trial_start":
        row = pick("""SELECT customer_id FROM customers c WHERE NOT EXISTS
                      (SELECT FROM subscriptions s WHERE s.customer_id = c.customer_id) ORDER BY 1""")
        if not row:
            return False
        db.execute("INSERT INTO subscriptions (customer_id, plan_id, status) VALUES (%s, %s, 'trial')",
                   (row[0], rng.choice(list(monthly_price))))

    elif event in STATUS_CHANGES:
        _, old, new = STATUS_CHANGES[event]
        row = pick("SELECT subscription_id FROM subscriptions WHERE status = ANY(%s) ORDER BY 1", old)
        if not row:
            return False
        db.execute("UPDATE subscriptions SET status = %s, updated_at = now() WHERE subscription_id = %s",
                   (new, row[0]))

    elif event in ("upgrade", "downgrade"):
        row = pick("SELECT subscription_id, plan_id FROM subscriptions WHERE status = 'active' ORDER BY 1")
        if not row:
            return False
        now = monthly_price[row[1]]
        plans = [p for p, price in monthly_price.items() if (price > now if event == "upgrade" else price < now)]
        if not plans:
            return False
        db.execute("UPDATE subscriptions SET plan_id = %s, updated_at = now() WHERE subscription_id = %s",
                   (rng.choice(plans), row[0]))

    elif event == "edit_customer":
        row = pick("SELECT customer_id FROM customers ORDER BY 1")
        if not row:
            return False
        db.execute("UPDATE customers SET email = %s, updated_at = now() WHERE customer_id = %s", (email(), row[0]))

    elif event == "delete_customer":
        # Only customers with nothing live, so a delete never silently removes MRR.
        row = pick("""SELECT customer_id FROM customers c WHERE NOT EXISTS
                      (SELECT FROM subscriptions s WHERE s.customer_id = c.customer_id
                       AND s.status IN ('trial', 'active', 'past_due')) ORDER BY 1""")
        if not row:
            return False
        with db.transaction():
            db.execute("DELETE FROM subscriptions WHERE customer_id = %s AND status IN ('expired', 'canceled')", row)
            db.execute("DELETE FROM customers WHERE customer_id = %s", row)

    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=100, help="how many changes to make; 0 = until stopped")
    parser.add_argument("--rate", type=float, default=10, help="changes per second")
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    if args.events < 0 or args.rate <= 0:
        parser.error("--events must be 0 or more, --rate must be above 0")

    rng = random.Random(args.seed)
    done = collections.Counter()
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        monthly_price = dict(db.execute("""SELECT plan_id, price_cents / CASE billing_period
            WHEN 'annual' THEN 12.0 ELSE 1 END FROM plans ORDER BY plan_id""").fetchall())
        while args.events == 0 or done.total() < args.events:
            event = rng.choices(list(WEIGHTS), list(WEIGHTS.values()))[0]
            if run_event(db, rng, event, monthly_price):
                done[event] += 1
                if done.total() % 50 == 0:
                    print(f"{done.total()} changes made")
                time.sleep(1 / args.rate)
    print("Finished:", dict(done))


if __name__ == "__main__":
    main()
