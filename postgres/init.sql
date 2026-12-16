-- VoucherStream source schema (runs once, when the Postgres volume is first created)

CREATE TABLE brands (
  brand_id   SERIAL PRIMARY KEY,
  name       TEXT NOT NULL,
  category   TEXT NOT NULL
);

CREATE TABLE users (
  user_id    SERIAL PRIMARY KEY,
  name       TEXT NOT NULL,
  email      TEXT NOT NULL,
  city       TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
  order_id   BIGSERIAL PRIMARY KEY,
  user_id    INT NOT NULL REFERENCES users(user_id),
  brand_id   INT NOT NULL REFERENCES brands(brand_id),
  amount     NUMERIC(10,2) NOT NULL CHECK (amount > 0),
  status     TEXT NOT NULL,  -- CREATED, PAID, FAILED, ISSUED, REDEEMED, REFUNDED
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE payments (
  payment_id     BIGSERIAL PRIMARY KEY,
  order_id       BIGINT NOT NULL REFERENCES orders(order_id),
  user_id        INT NOT NULL,
  amount         NUMERIC(10,2) NOT NULL,
  method         TEXT NOT NULL,  -- UPI, CARD, NETBANKING, WALLET
  status         TEXT NOT NULL,  -- SUCCESS, FAILED
  failure_reason TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE redemptions (
  redemption_id BIGSERIAL PRIMARY KEY,
  order_id      BIGINT NOT NULL REFERENCES orders(order_id),
  amount        NUMERIC(10,2) NOT NULL,
  redeemed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Send the full old row in UPDATE events (fills Debezium's "before" field)
ALTER TABLE orders REPLICA IDENTITY FULL;

-- Fictional brands
INSERT INTO brands (name, category) VALUES
  ('Amazon',  'Marketplace'),
  ('Lifestyle',  'Fashion'),
  ('BurgerKing',  'Food'),
  ('Netflix',   'Entertainment'),
  ('RelianceDigital',   'Electronics'),
  ('SugarCosmetics',    'Beauty'),
  ('MakeMyTrip',  'Travel'),
  ('FirstCry',  'Baby');
