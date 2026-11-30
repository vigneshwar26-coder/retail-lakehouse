# Silver cleaning rules (from raw profiling)

Source: quality/raw_profile.md

| Table | Issue found | Rule applied in Silver |
|---|---|---|
| geolocation | 261,831 exact duplicate rows; no unique key | Drop duplicates; aggregate to one row per zip_code_prefix (avg lat/lng) |
| orders | Nulls in approved/carrier/delivered dates | Keep nulls (valid for undelivered orders); check delivered orders have a delivery date |
| order_reviews | review_id not unique (814) | Key = (review_id, order_id); keep latest review per order |
| products | 610 null categories; 2 null dimensions; misspelled columns | category -> 'unknown'; keep dimension nulls; rename *_lenght -> *_length |
| products | 13 products with untranslated category | Left join translation; fall back to Portuguese name |
| customers | customer_id is per order (99,441) vs 96,096 real customers | Carry customer_unique_id; dim_customer is keyed on it |
| orders | 775 orders without items | Keep in fact_orders; absent from fact_order_items |
| all tables | Bad rows from incremental feed (null keys, negative prices, unknown FKs) | Route to quarantine with a reject reason instead of failing the load |
