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

# # Bronze and Silver
#
# This notebook *defines* materialized lake views. Run it when a definition changes. The daily refresh
# belongs to the lakehouse schedule, which works out the order from the definitions.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS quarantine;
# MAGIC CREATE SCHEMA IF NOT EXISTS gold;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Bronze: files as delivered
#
# Every column is text and every row is kept. `bronze.app_events` is not here: it is a shortcut to the
# Delta copy of the Eventhouse table.

# CELL ********************

context = notebookutils.runtime.context
LANDING = (
    f"abfss://{context['defaultLakehouseWorkspaceId']}@onelake.dfs.fabric.microsoft.com"
    f"/{context['defaultLakehouseId']}/Files/landing"
)
ENTITIES = {
    "orders": "order_id, customer_id, store_id, order_ts, provider, discount, amount, refund_amount, "
    "status, promised_minutes, delivered_ts",
    "order_items": "order_id, product_id, quantity, unit_price",
    "customers": "customer_id, customer_name, email, city, segment",
    "stores": "store_id, store_name, city, promised_minutes",
    "products": "product_id, product_name, category, price",
}
for entity, columns in ENTITIES.items():
    # The file name carries the date. FIXED stops the refresh if the source changes its columns.
    spark.sql(f"""
        CREATE OR REPLACE MATERIALIZED LAKE VIEW bronze.{entity}
        USING OneLake_Files
        OPTIONS ('format' = 'parquet', 'path' = '{LANDING}/{entity}/')
        TBLPROPERTIES (
            'schema_mode' = 'FIXED',
            'refresh_mode' = 'APPEND_ONLY',
            'delta.enableChangeDataFeed' = 'true'
        )
        AS SELECT {columns},
                  TO_DATE(REGEXP_EXTRACT(__filepath__, '([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})[.]parquet', 1)) AS file_date
    """)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Silver orders: typed, newest version, bad rows set aside
#
# `TRY_CAST` turns an unreadable value into NULL. A plain `CAST` would do the same on one Spark runtime
# and stop the refresh on another, depending on the ANSI setting.
#
# `orders_typed` holds every order. `silver.orders` and `quarantine.orders` split it in two, so
# typed = silver + quarantine always holds and a difference in totals can be explained.
#
# An order time before 2020, or later than its own file, counts as unreadable. One order in the year 9999 would
# otherwise stretch `gold.dim_date` over 8,000 years. The time is checked before the newest version is chosen, so that
# a copy with a broken time never replaces a good one from the same file.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.orders_typed
# MAGIC TBLPROPERTIES ("delta.enableChangeDataFeed" = "true")
# MAGIC AS
# MAGIC SELECT TRY_CAST(order_id AS BIGINT)              AS order_id,
# MAGIC        order_id                                  AS order_id_as_sent,
# MAGIC        TRY_CAST(customer_id AS BIGINT)           AS customer_id,
# MAGIC        customer_id                               AS customer_id_as_sent,
# MAGIC        store_id,
# MAGIC        checked_ts                                AS order_ts,
# MAGIC        order_ts                                  AS order_ts_as_sent,
# MAGIC        provider,
# MAGIC        TRY_CAST(discount AS DECIMAL(18, 2))      AS discount,
# MAGIC        TRY_CAST(amount AS DECIMAL(18, 2))        AS amount,
# MAGIC        amount                                    AS amount_as_sent,
# MAGIC        TRY_CAST(refund_amount AS DECIMAL(18, 2)) AS refund_amount,
# MAGIC        status,
# MAGIC        TRY_CAST(promised_minutes AS INT)         AS promised_minutes,
# MAGIC        TRY_CAST(delivered_ts AS TIMESTAMP)       AS delivered_ts,
# MAGIC        file_date
# MAGIC FROM (
# MAGIC     SELECT *,
# MAGIC            ROW_NUMBER() OVER (
# MAGIC                PARTITION BY TRY_CAST(order_id AS BIGINT)
# MAGIC                ORDER BY file_date DESC, checked_ts DESC NULLS LAST,
# MAGIC                         TRY_CAST(delivered_ts AS TIMESTAMP) DESC, status DESC
# MAGIC            ) AS version
# MAGIC     FROM (
# MAGIC         SELECT *,
# MAGIC                CASE WHEN TRY_CAST(order_ts AS TIMESTAMP) >= TIMESTAMP '2020-01-01 00:00:00'
# MAGIC                      AND TRY_CAST(order_ts AS TIMESTAMP) < DATE_ADD(file_date, 2)
# MAGIC                     THEN TRY_CAST(order_ts AS TIMESTAMP) END AS checked_ts
# MAGIC         FROM bronze.orders
# MAGIC         WHERE TRY_CAST(order_id AS BIGINT) IS NOT NULL
# MAGIC     )
# MAGIC )
# MAGIC WHERE version = 1
# MAGIC UNION ALL
# MAGIC SELECT TRY_CAST(order_id AS BIGINT)              AS order_id,
# MAGIC        order_id                                  AS order_id_as_sent,
# MAGIC        TRY_CAST(customer_id AS BIGINT)           AS customer_id,
# MAGIC        customer_id                               AS customer_id_as_sent,
# MAGIC        store_id,
# MAGIC        checked_ts                                AS order_ts,
# MAGIC        order_ts                                  AS order_ts_as_sent,
# MAGIC        provider,
# MAGIC        TRY_CAST(discount AS DECIMAL(18, 2))      AS discount,
# MAGIC        TRY_CAST(amount AS DECIMAL(18, 2))        AS amount,
# MAGIC        amount                                    AS amount_as_sent,
# MAGIC        TRY_CAST(refund_amount AS DECIMAL(18, 2)) AS refund_amount,
# MAGIC        status,
# MAGIC        TRY_CAST(promised_minutes AS INT)         AS promised_minutes,
# MAGIC        TRY_CAST(delivered_ts AS TIMESTAMP)       AS delivered_ts,
# MAGIC        file_date
# MAGIC FROM (
# MAGIC     SELECT *,
# MAGIC            CASE WHEN TRY_CAST(order_ts AS TIMESTAMP) >= TIMESTAMP '2020-01-01 00:00:00'
# MAGIC                  AND TRY_CAST(order_ts AS TIMESTAMP) < DATE_ADD(file_date, 2)
# MAGIC                 THEN TRY_CAST(order_ts AS TIMESTAMP) END AS checked_ts
# MAGIC     FROM bronze.orders
# MAGIC     WHERE TRY_CAST(order_id AS BIGINT) IS NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.orders
# MAGIC (
# MAGIC     CONSTRAINT has_order CHECK (order_id IS NOT NULL AND order_ts IS NOT NULL) ON MISMATCH DROP,
# MAGIC     CONSTRAINT has_customer CHECK (customer_id IS NOT NULL) ON MISMATCH DROP,
# MAGIC     CONSTRAINT valid_amount CHECK (amount IS NOT NULL AND amount >= 0) ON MISMATCH DROP
# MAGIC )
# MAGIC TBLPROPERTIES ("delta.enableChangeDataFeed" = "true")
# MAGIC AS
# MAGIC SELECT order_id, customer_id, store_id, order_ts, provider, discount, amount, refund_amount,
# MAGIC        status, promised_minutes, delivered_ts,
# MAGIC        -- The business day is Indian time; timestamps stay in UTC.
# MAGIC        TO_DATE(FROM_UTC_TIMESTAMP(order_ts, 'Asia/Kolkata')) AS order_date
# MAGIC FROM silver.orders_typed;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW quarantine.orders
# MAGIC AS
# MAGIC SELECT order_id, order_id_as_sent, customer_id, customer_id_as_sent, store_id,
# MAGIC        order_ts, order_ts_as_sent, amount_as_sent, status, file_date,
# MAGIC        CONCAT_WS(', ',
# MAGIC            IF(order_id IS NULL OR order_ts IS NULL, 'has_order', NULL),
# MAGIC            IF(customer_id IS NULL, 'has_customer', NULL),
# MAGIC            IF(amount IS NULL OR amount < 0, 'valid_amount', NULL)) AS failed_rules
# MAGIC FROM silver.orders_typed
# MAGIC WHERE order_id IS NULL OR order_ts IS NULL OR customer_id IS NULL OR amount IS NULL OR amount < 0;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## The other entities
#
# Names and e-mail addresses stop here: nothing after Bronze needs them.
#
# Repeats are found by the typed key, so `007` and `7` are one customer. A key that is not a number is compared as
# sent. The columns after `file_date` only make the choice between two rows of one file the same in every refresh.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.order_items
# MAGIC TBLPROPERTIES ("delta.enableChangeDataFeed" = "true")
# MAGIC AS
# MAGIC SELECT TRY_CAST(order_id AS BIGINT)           AS order_id,
# MAGIC        TRY_CAST(product_id AS INT)            AS product_id,
# MAGIC        TRY_CAST(quantity AS INT)              AS quantity,
# MAGIC        TRY_CAST(unit_price AS DECIMAL(18, 2)) AS unit_price
# MAGIC FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (
# MAGIC                PARTITION BY COALESCE(CAST(TRY_CAST(order_id AS BIGINT) AS STRING), order_id),
# MAGIC                             COALESCE(CAST(TRY_CAST(product_id AS INT) AS STRING), product_id)
# MAGIC                ORDER BY file_date DESC, quantity DESC, unit_price DESC
# MAGIC            ) AS version
# MAGIC     FROM bronze.order_items
# MAGIC )
# MAGIC WHERE version = 1;
# MAGIC
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.customers
# MAGIC TBLPROPERTIES ("delta.enableChangeDataFeed" = "true")
# MAGIC AS
# MAGIC SELECT TRY_CAST(customer_id AS BIGINT) AS customer_id, city, segment
# MAGIC FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (
# MAGIC                PARTITION BY COALESCE(CAST(TRY_CAST(customer_id AS BIGINT) AS STRING), customer_id)
# MAGIC                ORDER BY file_date DESC, city, segment
# MAGIC            ) AS version
# MAGIC     FROM bronze.customers
# MAGIC )
# MAGIC WHERE version = 1;
# MAGIC
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.stores
# MAGIC TBLPROPERTIES ("delta.enableChangeDataFeed" = "true")
# MAGIC AS
# MAGIC SELECT store_id, store_name, city, TRY_CAST(promised_minutes AS INT) AS promised_minutes
# MAGIC FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY file_date DESC, store_name, city, promised_minutes) AS version
# MAGIC     FROM bronze.stores
# MAGIC )
# MAGIC WHERE version = 1;
# MAGIC
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.products
# MAGIC TBLPROPERTIES ("delta.enableChangeDataFeed" = "true")
# MAGIC AS
# MAGIC SELECT TRY_CAST(product_id AS INT) AS product_id, product_name, category,
# MAGIC        TRY_CAST(price AS DECIMAL(18, 2)) AS price
# MAGIC FROM (
# MAGIC     SELECT *, ROW_NUMBER() OVER (
# MAGIC                PARTITION BY COALESCE(CAST(TRY_CAST(product_id AS INT) AS STRING), product_id)
# MAGIC                ORDER BY file_date DESC, product_name, category, price
# MAGIC            ) AS version
# MAGIC     FROM bronze.products
# MAGIC )
# MAGIC WHERE version = 1;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Payments, from the live events
#
# OneLake receives `AppEvents`, not the deduplicated view on top of it, so repeats are removed again here.

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.payments
# MAGIC TBLPROPERTIES ("delta.enableChangeDataFeed" = "true")
# MAGIC AS
# MAGIC SELECT event_id,
# MAGIC        TRY_CAST(order_id AS BIGINT)       AS order_id,
# MAGIC        store_id,
# MAGIC        provider,
# MAGIC        event_time                         AS paid_at,
# MAGIC        TO_DATE(FROM_UTC_TIMESTAMP(event_time, 'Asia/Kolkata')) AS payment_date,
# MAGIC        event_type = 'payment_succeeded'   AS succeeded,
# MAGIC        TRY_CAST(amount AS DECIMAL(18, 2)) AS amount
# MAGIC FROM (
# MAGIC     SELECT *,
# MAGIC            ROW_NUMBER() OVER (
# MAGIC                PARTITION BY event_id
# MAGIC                ORDER BY ingested_at, event_time, order_id
# MAGIC            ) AS copy
# MAGIC     FROM bronze.app_events
# MAGIC     WHERE event_type IN ('payment_succeeded', 'payment_failed')
# MAGIC       AND event_id IS NOT NULL
# MAGIC )
# MAGIC WHERE copy = 1;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
