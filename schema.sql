CREATE TABLE plans (
    plan_id        int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name           text NOT NULL,
    billing_period text NOT NULL CHECK (billing_period IN ('monthly', 'annual')),
    price_cents    int NOT NULL CHECK (price_cents > 0), -- whole cents, so sums are exact
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE customers (
    customer_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        text NOT NULL,
    email       text NOT NULL,
    country     text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- No ON DELETE CASCADE: Postgres refuses to delete a customer who still has subscriptions.
CREATE TABLE subscriptions (
    subscription_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id     int NOT NULL REFERENCES customers,
    plan_id         int NOT NULL REFERENCES plans,
    status          text NOT NULL CHECK (status IN ('trial', 'active', 'past_due', 'expired', 'canceled')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- Put the whole old row in the change log for updates and deletes.
ALTER TABLE plans         REPLICA IDENTITY FULL;
ALTER TABLE customers     REPLICA IDENTITY FULL;
ALTER TABLE subscriptions REPLICA IDENTITY FULL;

-- A new price is a new plan row. The billing period is locked too, because it also changes MRR.
CREATE FUNCTION reject_plan_price_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'plan prices cannot be edited: insert a new plan instead';
END $$;

CREATE TRIGGER plan_price_is_fixed BEFORE UPDATE ON plans
FOR EACH ROW
WHEN ((OLD.price_cents, OLD.billing_period) IS DISTINCT FROM (NEW.price_cents, NEW.billing_period))
EXECUTE FUNCTION reject_plan_price_change();

INSERT INTO plans (name, billing_period, price_cents) VALUES
    ('Basic', 'monthly',  1000), ('Basic', 'annual',  10200),
    ('Pro',   'monthly',  3000), ('Pro',   'annual',  30000),
    ('Team',  'monthly', 10000), ('Team',  'annual', 102000);
