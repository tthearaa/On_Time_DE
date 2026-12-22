-- Access control for the warehouse. Run by src/03b_warehouse.py after every load,
-- because DROP SCHEMA dw CASCADE removes the grants together with the tables.
-- Passwords here are for the class demo only.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'olist_etl') THEN
    CREATE ROLE olist_etl LOGIN PASSWORD 'etl_demo';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'olist_analyst') THEN
    CREATE ROLE olist_analyst LOGIN PASSWORD 'analyst_demo';
  END IF;
END $$;

GRANT USAGE ON SCHEMA dw TO olist_etl, olist_analyst;

-- olist_etl: the pipeline account. Can read and change data, cannot drop tables.
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA dw TO olist_etl;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA dw TO olist_etl;

-- olist_analyst: read-only, and without the source system identifiers of customers and sellers.
GRANT SELECT ON ALL TABLES IN SCHEMA dw TO olist_analyst;
REVOKE SELECT ON dw.dim_customer, dw.dim_seller FROM olist_analyst;
GRANT SELECT (customer_key, city, state, region) ON dw.dim_customer TO olist_analyst;
GRANT SELECT (seller_key, city, state) ON dw.dim_seller TO olist_analyst;
