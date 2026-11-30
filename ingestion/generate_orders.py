"""Simulate a live e-commerce feed: write a batch of NEW orders as CSV files.

Output: data/incoming/batch_<timestamp>/{customers,orders,order_items,order_payments}.csv
        (same columns as the Olist files, so the pipeline treats them identically)

On purpose, each batch contains:
  * returning customers (existing customer_unique_id) and brand-new customers
  * some returning customers who MOVED city        -> SCD2 snapshot must keep history
  * ~3% bad rows (unknown product, negative price,
    missing customer, negative payment)            -> must end up in quarantine

Run: python ingestion/generate_orders.py --orders 300 --order-date 2026-11-30
"""
import argparse
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

RAW = Path("raw_data")
OUT = Path("data/incoming")
TS = "%Y-%m-%d %H:%M:%S"
# New orders are recent, so none are delivered yet
STATUSES = ["created", "approved", "invoiced", "processing", "shipped"]
STATUS_WEIGHTS = [10, 20, 25, 25, 20]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]
PAYMENT_WEIGHTS = [74, 19, 5, 2]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--orders", type=int, default=300)
    p.add_argument("--order-date", default=datetime.now().strftime("%Y-%m-%d"))
    p.add_argument("--bad-rate", type=float, default=0.03)
    p.add_argument("--move-rate", type=float, default=0.10,
                   help="share of returning customers who moved city")
    p.add_argument("--seed", type=int, help="fix randomness for repeatable demos")
    a = p.parse_args()

    rnd = random.Random(a.seed)
    fake = Faker("pt_BR")
    if a.seed is not None:
        Faker.seed(a.seed)

    # Reference data from the real dataset, so products/sellers/locations are realistic
    customers = pd.read_csv(RAW / "olist_customers_dataset.csv", dtype=str)
    items_ref = pd.read_csv(RAW / "olist_order_items_dataset.csv", dtype=str,
                            usecols=["product_id", "seller_id", "price", "freight_value"])
    loc_cols = ["customer_zip_code_prefix", "customer_city", "customer_state"]
    locations = customers[loc_cols].drop_duplicates().reset_index(drop=True)
    known = customers.drop_duplicates("customer_unique_id").reset_index(drop=True)

    day = datetime.strptime(a.order_date, "%Y-%m-%d")
    cust_rows, order_rows, item_rows, pay_rows = [], [], [], []
    injected = {"null_customer_id": 0, "unknown_product": 0, "bad_price": 0, "bad_payment_value": 0}
    returning = moved = 0

    for _ in range(a.orders):
        customer_id = fake.uuid4().replace("-", "")
        if rnd.random() < 0.6:                                   # returning customer
            c = known.iloc[rnd.randrange(len(known))]
            unique_id = c["customer_unique_id"]
            loc = c[loc_cols]
            returning += 1
            if rnd.random() < a.move_rate:                       # ...who moved city
                loc = locations.iloc[rnd.randrange(len(locations))]
                moved += 1
        else:                                                    # brand-new customer
            unique_id = fake.uuid4().replace("-", "")
            loc = locations.iloc[rnd.randrange(len(locations))]
        cust_rows.append({
            "customer_id": customer_id,
            "customer_unique_id": unique_id,
            "customer_zip_code_prefix": loc["customer_zip_code_prefix"],
            "customer_city": loc["customer_city"],
            "customer_state": loc["customer_state"],
        })

        order_id = fake.uuid4().replace("-", "")
        purchased = day + timedelta(seconds=rnd.randrange(86_400))
        status = rnd.choices(STATUSES, STATUS_WEIGHTS)[0]
        approved = purchased + timedelta(minutes=rnd.randint(5, 600)) if status != "created" else None
        shipped = purchased + timedelta(hours=rnd.randint(2, 12)) if status == "shipped" else None
        estimated = (purchased + timedelta(days=rnd.randint(10, 30))).replace(hour=0, minute=0, second=0)
        bad_customer = rnd.random() < a.bad_rate
        injected["null_customer_id"] += bad_customer
        order_rows.append({
            "order_id": order_id,
            "customer_id": None if bad_customer else customer_id,
            "order_status": status,
            "order_purchase_timestamp": purchased.strftime(TS),
            "order_approved_at": approved.strftime(TS) if approved else None,
            "order_delivered_carrier_date": shipped.strftime(TS) if shipped else None,
            "order_delivered_customer_date": None,
            "order_estimated_delivery_date": estimated.strftime(TS),
        })

        order_total = 0.0
        for n in range(1, rnd.choice([1, 1, 1, 2, 2, 3]) + 1):
            src = items_ref.iloc[rnd.randrange(len(items_ref))]
            product_id, price = src["product_id"], float(src["price"])
            freight = float(src["freight_value"])
            r = rnd.random()
            if r < a.bad_rate:
                product_id = "UNKNOWN_" + fake.lexify("??????").upper()
                injected["unknown_product"] += 1
            elif r < 2 * a.bad_rate:
                price = -price
                injected["bad_price"] += 1
            item_rows.append({
                "order_id": order_id,
                "order_item_id": n,
                "product_id": product_id,
                "seller_id": src["seller_id"],
                "shipping_limit_date": (purchased + timedelta(days=rnd.randint(2, 7))).strftime(TS),
                "price": f"{price:.2f}",
                "freight_value": f"{freight:.2f}",
            })
            order_total += abs(price) + freight

        ptype = rnd.choices(PAYMENT_TYPES, PAYMENT_WEIGHTS)[0]
        value = round(order_total, 2)
        if rnd.random() < a.bad_rate:
            value = -value
            injected["bad_payment_value"] += 1
        pay_rows.append({
            "order_id": order_id,
            "payment_sequential": 1,
            "payment_type": ptype,
            "payment_installments": rnd.randint(1, 10) if ptype == "credit_card" else 1,
            "payment_value": f"{value:.2f}",
        })

    batch = f"batch_{day:%Y%m%d}_{datetime.now():%H%M%S%f}"
    out = OUT / batch
    out.mkdir(parents=True, exist_ok=True)
    for name, rows in [("customers", cust_rows), ("orders", order_rows),
                       ("order_items", item_rows), ("order_payments", pay_rows)]:
        pd.DataFrame(rows).to_csv(out / f"{name}.csv", index=False)

    print(f"Wrote {out}: {len(order_rows)} orders, {len(item_rows)} items, {len(pay_rows)} payments")
    print(f"Customers: {returning} returning ({moved} moved city), {a.orders - returning} new")
    print(f"Injected bad rows: {injected}")
    print("(Items/payments of orders with a missing customer will ALSO be quarantined as unknown_order.)")


if __name__ == "__main__":
    main()
