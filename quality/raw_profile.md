# Raw data profile (Olist)

## 1. Tables
| table | rows | columns | duplicate rows | columns with nulls (count) |
|---|---:|---:|---:|---|
| customers | 99,441 | 5 | 0 | - |
| geolocation | 1,000,163 | 5 | 261,831 | - |
| orders | 99,441 | 8 | 0 | order_approved_at (160), order_delivered_carrier_date (1,783), order_delivered_customer_date (2,965) |
| order_items | 112,650 | 7 | 0 | - |
| order_payments | 103,886 | 5 | 0 | - |
| order_reviews | 99,224 | 7 | 0 | review_comment_title (87,656), review_comment_message (58,247) |
| products | 32,951 | 9 | 0 | product_category_name (610), product_name_lenght (610), product_description_lenght (610), product_photos_qty (610), product_weight_g (2), product_length_cm (2), product_height_cm (2), product_width_cm (2) |
| sellers | 3,095 | 4 | 0 | - |
| category_translation | 71 | 2 | 0 | - |

## 2. Primary key checks
| table | key | duplicate keys | result |
|---|---|---:|---|
| customers | customer_id | 0 | OK |
| orders | order_id | 0 | OK |
| order_items | order_id, order_item_id | 0 | OK |
| order_payments | order_id, payment_sequential | 0 | OK |
| order_reviews | review_id | 814 | NOT UNIQUE |
| products | product_id | 0 | OK |
| sellers | seller_id | 0 | OK |
| category_translation | product_category_name | 0 | OK |

## 3. Relationship checks (orphans = child values missing in parent)
| child.column | parent.column | orphans | result |
|---|---|---:|---|
| orders.customer_id | customers.customer_id | 0 | OK |
| order_items.order_id | orders.order_id | 0 | OK |
| order_items.product_id | products.product_id | 0 | OK |
| order_items.seller_id | sellers.seller_id | 0 | OK |
| order_payments.order_id | orders.order_id | 0 | OK |
| order_reviews.order_id | orders.order_id | 0 | OK |
| products.product_category_name | category_translation.product_category_name | 13 | ORPHANS FOUND |

## 4. Business facts
- Purchase dates: 2016-09-04 to 2018-10-17
- customer_id rows: 99,441; real unique customers (customer_unique_id): 96,096
- Orders with no items: 775
- Order status counts:
  - delivered: 96,478
  - shipped: 1,107
  - canceled: 625
  - unavailable: 609
  - invoiced: 314
  - processing: 301
  - created: 5
  - approved: 2