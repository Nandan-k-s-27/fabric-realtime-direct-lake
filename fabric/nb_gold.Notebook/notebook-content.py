# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "747d2ba1-bb0d-5629-b762-1031b9bd6b73",
# META       "default_lakehouse_name": "lh_core",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "747d2ba1-bb0d-5629-b762-1031b9bd6b73"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Gold: the star schema
#
# Keys are integers, which Direct Lake loads and joins faster than text.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.dim_store
# MAGIC AS
# MAGIC SELECT TRY_CAST(SUBSTRING(store_id, 2) AS INT) AS store_key, store_id, store_name, city, promised_minutes
# MAGIC FROM silver.stores;
# MAGIC
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.dim_product
# MAGIC AS
# MAGIC SELECT product_id AS product_key, product_name, category, price AS list_price
# MAGIC FROM silver.products;
# MAGIC
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.dim_customer
# MAGIC AS
# MAGIC SELECT customer_id AS customer_key, city AS home_city, segment
# MAGIC FROM silver.customers;
# MAGIC
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.dim_date
# MAGIC AS
# MAGIC SELECT CAST(DATE_FORMAT(date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC        date,
# MAGIC        YEAR(date)                    AS year,
# MAGIC        CONCAT('Q', QUARTER(date))    AS quarter,
# MAGIC        DATE_FORMAT(date, 'yyyy-MM')  AS month,
# MAGIC        DATE_FORMAT(date, 'EEEE')     AS weekday,
# MAGIC        WEEKDAY(date) + 1             AS weekday_no,
# MAGIC        WEEKDAY(date) >= 5            AS is_weekend
# MAGIC FROM (
# MAGIC     SELECT EXPLODE(SEQUENCE(TRUNC(MIN(day), 'YEAR'), LAST_DAY(ADD_MONTHS(TRUNC(MAX(day), 'YEAR'), 11)))) AS date
# MAGIC     FROM (
# MAGIC         SELECT order_date AS day FROM silver.orders
# MAGIC         UNION ALL
# MAGIC         SELECT payment_date AS day FROM silver.payments
# MAGIC     )
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Orders
#
# `repeated_within_30d` is filled only for a customer's first completed order, and only when 30 days have
# passed since. Counting recent customers as "did not return" would make the rate look worse every month end.
# It is 1, 0 or NULL rather than a boolean, because DAX treats a blank boolean as FALSE.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.fact_orders
# MAGIC AS
# MAGIC WITH completed AS (
# MAGIC     SELECT order_id,
# MAGIC            order_ts,
# MAGIC            ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS nth,
# MAGIC            LEAD(order_ts) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS next_ts
# MAGIC     FROM silver.orders
# MAGIC     WHERE status IN ('delivered', 'refunded')
# MAGIC ),
# MAGIC horizon AS (SELECT MAX(order_date) AS last_date FROM silver.orders)
# MAGIC SELECT o.order_id,
# MAGIC        CAST(DATE_FORMAT(o.order_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC        o.customer_id                                      AS customer_key,
# MAGIC        TRY_CAST(SUBSTRING(o.store_id, 2) AS INT)          AS store_key,
# MAGIC        o.provider,
# MAGIC        o.status,
# MAGIC        COALESCE(o.status IN ('delivered', 'refunded'), FALSE) AS is_completed,
# MAGIC        o.amount                                           AS order_amount,
# MAGIC        o.discount                                         AS discount_amount,
# MAGIC        o.refund_amount,
# MAGIC        CASE WHEN o.status IN ('delivered', 'refunded') THEN CAST(o.amount - o.refund_amount AS DECIMAL(18, 2))
# MAGIC             ELSE CAST(0 AS DECIMAL(18, 2)) END            AS net_amount,
# MAGIC        CAST((UNIX_MILLIS(o.delivered_ts) - UNIX_MILLIS(o.order_ts)) / 60000.0 AS DOUBLE) AS delivery_minutes,
# MAGIC        CASE WHEN o.status NOT IN ('delivered', 'refunded') THEN NULL
# MAGIC             WHEN UNIX_MILLIS(o.delivered_ts) - UNIX_MILLIS(o.order_ts) > o.promised_minutes * 60000L THEN 'Late'
# MAGIC             ELSE 'On time' END                            AS delivery_result,
# MAGIC        CASE WHEN c.nth = 1 AND DATE_ADD(o.order_date, 30) <= h.last_date
# MAGIC             THEN IF(c.next_ts <= o.order_ts + INTERVAL 30 DAYS, 1, 0) END AS repeated_within_30d
# MAGIC FROM silver.orders o
# MAGIC CROSS JOIN horizon h
# MAGIC LEFT JOIN completed c ON c.order_id = o.order_id;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.fact_order_items
# MAGIC AS
# MAGIC SELECT i.order_id, o.date_key, o.store_key, o.customer_key, i.product_id AS product_key,
# MAGIC        i.quantity, CAST(i.quantity * i.unit_price AS DECIMAL(18, 2)) AS gross_amount, o.is_completed
# MAGIC FROM silver.order_items i
# MAGIC JOIN gold.fact_orders o ON o.order_id = i.order_id;
# MAGIC
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.fact_payments
# MAGIC AS
# MAGIC SELECT event_id, order_id,
# MAGIC        CAST(DATE_FORMAT(payment_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC        TRY_CAST(SUBSTRING(store_id, 2) AS INT)            AS store_key,
# MAGIC        provider, paid_at, succeeded, amount
# MAGIC FROM silver.payments;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Who may see which city
#
# The semantic model's row-level security reads this table. It starts empty, so a new user sees nothing
# until a row is added. It is a normal table because people maintain it, and its rows never go into Git.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE TABLE IF NOT EXISTS gold.city_access (user_principal_name STRING, city STRING);

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
