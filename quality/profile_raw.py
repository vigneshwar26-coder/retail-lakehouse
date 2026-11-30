"""Profile the raw Olist CSVs: row counts, nulls, keys and table links.

The findings decide the cleaning rules for the Silver layer.
Run from the project folder:  python quality/profile_raw.py
"""
from pathlib import Path

import pandas as pd

RAW = Path("raw_data")
OUT = Path("quality") / "raw_profile.md"

FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

# The column(s) that SHOULD uniquely identify each row (geolocation has none)
KEYS = {
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "category_translation": ["product_category_name"],
}

# (child table, column) must exist in (parent table, column)
LINKS = [
    ("orders", "customer_id", "customers", "customer_id"),
    ("order_items", "order_id", "orders", "order_id"),
    ("order_items", "product_id", "products", "product_id"),
    ("order_items", "seller_id", "sellers", "seller_id"),
    ("order_payments", "order_id", "orders", "order_id"),
    ("order_reviews", "order_id", "orders", "order_id"),
    ("products", "product_category_name", "category_translation", "product_category_name"),
]

lines = []


def out(text: str = "") -> None:
    print(text)
    lines.append(text)


dfs = {name: pd.read_csv(RAW / file) for name, file in FILES.items()}

out("# Raw data profile (Olist)")
out()
out("## 1. Tables")
out("| table | rows | columns | duplicate rows | columns with nulls (count) |")
out("|---|---:|---:|---:|---|")
for name, df in dfs.items():
    nulls = df.isna().sum()
    nulls = nulls[nulls > 0]
    null_txt = ", ".join(f"{c} ({n:,})" for c, n in nulls.items()) or "-"
    out(f"| {name} | {len(df):,} | {df.shape[1]} | {df.duplicated().sum():,} | {null_txt} |")

out()
out("## 2. Primary key checks")
out("| table | key | duplicate keys | result |")
out("|---|---|---:|---|")
for name, cols in KEYS.items():
    dupes = dfs[name].duplicated(subset=cols).sum()
    result = "OK" if dupes == 0 else "NOT UNIQUE"
    out(f"| {name} | {', '.join(cols)} | {dupes:,} | {result} |")

out()
out("## 3. Relationship checks (orphans = child values missing in parent)")
out("| child.column | parent.column | orphans | result |")
out("|---|---|---:|---|")
for child, ccol, parent, pcol in LINKS:
    values = dfs[child][ccol].dropna()
    orphans = (~values.isin(dfs[parent][pcol])).sum()
    result = "OK" if orphans == 0 else "ORPHANS FOUND"
    out(f"| {child}.{ccol} | {parent}.{pcol} | {orphans:,} | {result} |")

out()
out("## 4. Business facts")
orders = dfs["orders"]
customers = dfs["customers"]
ts = pd.to_datetime(orders["order_purchase_timestamp"])
out(f"- Purchase dates: {ts.min():%Y-%m-%d} to {ts.max():%Y-%m-%d}")
out(f"- customer_id rows: {len(customers):,}; real unique customers "
    f"(customer_unique_id): {customers['customer_unique_id'].nunique():,}")
no_items = (~orders["order_id"].isin(dfs["order_items"]["order_id"])).sum()
out(f"- Orders with no items: {no_items:,}")
out("- Order status counts:")
for status, n in orders["order_status"].value_counts().items():
    out(f"  - {status}: {n:,}")

OUT.write_text("\n".join(lines), encoding="utf-8")
print(f"\nSaved report to {OUT}")
