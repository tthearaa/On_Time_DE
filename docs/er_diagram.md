# Warehouse ER diagram (schema `dw`)

Star schema. The grain of the fact table is one row per order item.
GitHub renders the diagram below automatically.

```mermaid
erDiagram
    dim_customer ||--o{ fact_order_item : "customer_key"
    dim_seller ||--o{ fact_order_item : "seller_key"
    dim_product ||--o{ fact_order_item : "product_key"
    dim_payment_type ||--o{ fact_order_item : "payment_type_key"
    dim_date ||--o{ fact_order_item : "date_key"

    fact_order_item {
        text order_id PK
        int order_item_id PK
        date purchase_date PK "partition key (monthly)"
        int customer_key FK
        int seller_key FK
        int product_key FK
        int payment_type_key FK
        int date_key FK
        text order_status
        numeric price
        numeric freight_value
        real delivery_days
        int delay_days
        boolean is_late
        int review_score
    }
    dim_customer {
        serial customer_key PK
        text customer_id UK
        text city
        text state
        text region
    }
    dim_seller {
        serial seller_key PK
        text seller_id UK
        text city
        text state
    }
    dim_product {
        serial product_key PK
        text product_id UK
        text category
        numeric weight_g
    }
    dim_payment_type {
        serial payment_type_key PK
        text payment_type UK
    }
    dim_date {
        int date_key PK "YYYYMMDD"
        date full_date
        int year
        int month
        text year_month
        int weekday
    }
```

- `fact_order_item` is partitioned by month on `purchase_date` (28 partitions, 2016-09 to 2018-12) and indexed on the four dimension keys.
- `fact_flat` holds the same rows with no partitions or indexes. It exists only as the "before" side of the query timing test.
- Table definitions: `sql/schema.sql`. Load code: `src/03b_warehouse.py`.
