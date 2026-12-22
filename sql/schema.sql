DROP SCHEMA IF EXISTS dw CASCADE; CREATE SCHEMA dw;
CREATE TABLE dw.dim_customer(customer_key serial PRIMARY KEY, customer_id text UNIQUE, city text, state text, region text);
CREATE TABLE dw.dim_seller(seller_key serial PRIMARY KEY, seller_id text UNIQUE, city text, state text);
CREATE TABLE dw.dim_product(product_key serial PRIMARY KEY, product_id text UNIQUE, category text, weight_g numeric);
CREATE TABLE dw.dim_payment_type(payment_type_key serial PRIMARY KEY, payment_type text UNIQUE);
CREATE TABLE dw.dim_date(date_key int PRIMARY KEY, full_date date, year int, month int, year_month text, weekday int);
CREATE TABLE dw.fact_flat(order_id text, order_item_id int, customer_key int, seller_key int, product_key int, payment_type_key int, date_key int,
  purchase_date date, order_status text, price numeric, freight_value numeric, delivery_days real, delay_days int, is_late boolean, review_score int);
CREATE TABLE dw.fact_order_item(LIKE dw.fact_flat, PRIMARY KEY(order_id, order_item_id, purchase_date),
  FOREIGN KEY(customer_key) REFERENCES dw.dim_customer, FOREIGN KEY(seller_key) REFERENCES dw.dim_seller, FOREIGN KEY(product_key) REFERENCES dw.dim_product,
  FOREIGN KEY(payment_type_key) REFERENCES dw.dim_payment_type, FOREIGN KEY(date_key) REFERENCES dw.dim_date) PARTITION BY RANGE(purchase_date);
