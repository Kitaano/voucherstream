"""Writes realistic gift card activity into Postgres, forever.

Each order runs CREATED -> PAID -> ISSUED (or FAILED). Some cards are later
REDEEMED or REFUNDED. Every few minutes it injects two fraud patterns.
"""
import os
import random
import time
from decimal import Decimal

import psycopg
from faker import Faker

DSN = os.environ.get("PG_DSN", "postgresql://voucher:voucher@localhost:5432/voucherdb")
RATE = float(os.environ.get("EVENTS_PER_SEC", "2"))
FRAUD_EVERY = int(os.environ.get("FRAUD_EVERY", "300"))  # actions between fraud bursts

fake = Faker("en_IN")
DENOMINATIONS = [100, 250, 500, 1000, 2000, 5000]
METHODS = ["UPI"] * 5 + ["CARD"] * 3 + ["NETBANKING", "WALLET"]
FAIL_REASONS = ["INSUFFICIENT_FUNDS", "BANK_TIMEOUT", "WRONG_PIN", "RISK_DECLINED"]


def seed_users(cur, n=300):
    cur.execute("SELECT count(*) FROM users")
    if cur.fetchone()[0] > 0:
        return
    for _ in range(n):
        cur.execute(
            "INSERT INTO users (name, email, city) VALUES (%s, %s, %s)",
            (fake.name(), fake.email(), fake.city()),
        )


def place_order(conn, user_id, brand_id, amount, force_fail=False):
    """One order + one payment, in a single transaction."""
    failed = force_fail or random.random() < 0.08
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "INSERT INTO orders (user_id, brand_id, amount, status) "
            "VALUES (%s, %s, %s, 'CREATED') RETURNING order_id",
            (user_id, brand_id, amount),
        )
        order_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO payments (order_id, user_id, amount, method, status, failure_reason) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (
                order_id, user_id, amount, random.choice(METHODS),
                "FAILED" if failed else "SUCCESS",
                random.choice(FAIL_REASONS) if failed else None,
            ),
        )
        statuses = ["FAILED"] if failed else ["PAID", "ISSUED"]
        for status in statuses:  # each UPDATE becomes its own CDC event
            cur.execute(
                "UPDATE orders SET status = %s, updated_at = now() WHERE order_id = %s",
                (status, order_id),
            )


def redeem_one(conn):
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "SELECT order_id, amount FROM orders WHERE status = 'ISSUED' "
            "ORDER BY random() LIMIT 1 FOR UPDATE SKIP LOCKED"
        )
        row = cur.fetchone()
        if row is None:
            return
        order_id, amount = row
        cur.execute(
            "INSERT INTO redemptions (order_id, amount) VALUES (%s, %s)", (order_id, amount)
        )
        cur.execute(
            "UPDATE orders SET status = 'REDEEMED', updated_at = now() WHERE order_id = %s",
            (order_id,),
        )


def refund_one(conn):
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "UPDATE orders SET status = 'REFUNDED', updated_at = now() WHERE order_id = ("
            "  SELECT order_id FROM orders WHERE status = 'ISSUED' ORDER BY random() LIMIT 1)"
        )


def inject_fraud(conn, users, brands):
    """Pattern 1: 6 big orders in seconds. Pattern 2: 4 failed payments in a row."""
    velocity_user, burst_user = random.sample(users, 2)
    for _ in range(6):
        place_order(conn, velocity_user, random.choice(brands), Decimal(5000))
    for _ in range(4):
        place_order(conn, burst_user, random.choice(brands), Decimal(2000), force_fail=True)
    print(f"fraud injected: velocity user {velocity_user}, failed-burst user {burst_user}")


def run():
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            seed_users(cur)
            cur.execute("SELECT brand_id FROM brands")
            brands = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT user_id FROM users")
            users = [r[0] for r in cur.fetchall()]
        print(f"generator started: {len(users)} users, {len(brands)} brands, {RATE}/s")
        tick = 0
        while True:
            tick += 1
            roll = random.random()
            if roll < 0.70:
                place_order(conn, random.choice(users), random.choice(brands),
                            Decimal(random.choice(DENOMINATIONS)))
            elif roll < 0.93:
                redeem_one(conn)
            else:
                refund_one(conn)
            if tick % FRAUD_EVERY == 0:
                inject_fraud(conn, users, brands)
            if tick % 100 == 0:
                print(f"{tick} actions written")
            time.sleep(1 / RATE)


if __name__ == "__main__":
    while True:
        try:
            run()
        except psycopg.OperationalError as exc:
            print(f"database not ready ({exc}); retrying in 3s")
            time.sleep(3)
