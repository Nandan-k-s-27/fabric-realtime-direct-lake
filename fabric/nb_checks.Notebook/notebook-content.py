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

# # Data tests
#
# Each query counts bad rows, so 0 is a pass. Runs after every refresh and before every promotion.

# PARAMETERS CELL ********************

# JSON text with the generator's own totals, from manifest.json. Empty on a normal day, when nobody knows
# the right answer in advance.
expected = ""
# False for a backfill or a demo with fixed dates.
check_freshness = True

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def unique(table, key):
    return f"SELECT COUNT(*) FROM (SELECT {key} FROM {table} GROUP BY {key} HAVING COUNT(*) > 1 OR {key} IS NULL)"


def resolves(fact, dim, key):
    return f"SELECT COUNT(*) FROM {fact} f LEFT ANTI JOIN {dim} d ON d.{key} = f.{key}"


CHECKS = {
    "dim_store key": unique("gold.dim_store", "store_key"),
    "dim_product key": unique("gold.dim_product", "product_key"),
    "dim_customer key": unique("gold.dim_customer", "customer_key"),
    "dim_date key": unique("gold.dim_date", "date_key"),
    "fact_orders key": unique("gold.fact_orders", "order_id"),
    "fact_payments key": unique("gold.fact_payments", "event_id"),
    "orders to store": resolves("gold.fact_orders", "gold.dim_store", "store_key"),
    "orders to customer": resolves("gold.fact_orders", "gold.dim_customer", "customer_key"),
    "orders to date": resolves("gold.fact_orders", "gold.dim_date", "date_key"),
    "items to product": resolves("gold.fact_order_items", "gold.dim_product", "product_key"),
    "payments to store": resolves("gold.fact_payments", "gold.dim_store", "store_key"),
    "payments to date": resolves("gold.fact_payments", "gold.dim_date", "date_key"),
    "every order is in Silver or quarantine": """
        SELECT ABS((SELECT COUNT(DISTINCT TRY_CAST(order_id AS BIGINT))
                         + COUNT_IF(TRY_CAST(order_id AS BIGINT) IS NULL) FROM bronze.orders)
                 - (SELECT COUNT(*) FROM silver.orders) - (SELECT COUNT(*) FROM quarantine.orders))""",
    "Gold keeps every Silver order": """
        SELECT ABS((SELECT COUNT(*) FROM silver.orders) - (SELECT COUNT(*) FROM gold.fact_orders))""",
    "items add up to the order": """
        SELECT COUNT(*) FROM (
            SELECT o.order_id FROM gold.fact_orders o
            LEFT JOIN gold.fact_order_items i ON i.order_id = o.order_id
            GROUP BY o.order_id, o.order_amount, o.discount_amount
            HAVING NOT (COALESCE(SUM(i.gross_amount), 0) <=> o.order_amount + o.discount_amount))""",
    # Gold counts revenue only for the statuses it knows, so a new one would vanish from the report.
    "every status is known": """
        SELECT COUNT(*) FROM gold.fact_orders
        WHERE status IS NULL OR status NOT IN ('delivered', 'refunded', 'cancelled')""",
    "completed orders have a delivery time": """
        SELECT COUNT(*) FROM gold.fact_orders WHERE is_completed AND (delivery_minutes IS NULL OR delivery_minutes <= 0)""",
    "completed orders have promised minutes": """
        SELECT COUNT(*) FROM silver.orders WHERE status IN ('delivered', 'refunded') AND promised_minutes IS NULL""",
    "refund is not more than the order": """
        SELECT COUNT(*) FROM gold.fact_orders
        WHERE refund_amount IS NULL OR refund_amount > order_amount OR refund_amount < 0""",
    "quarantine below 1 percent": """
        SELECT IF((SELECT COUNT(*) FROM quarantine.orders) > 0.01 * (SELECT COUNT(*) FROM silver.orders_typed), 1, 0)""",
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

failed = {name: bad for name, query in CHECKS.items() if (bad := spark.sql(query).collect()[0][0]) != 0}
print(f"{len(CHECKS) - len(failed)} of {len(CHECKS)} checks pass")
if failed:
    raise AssertionError(f"Failed checks and bad rows: {json.dumps(failed)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Known totals
#
# The generator works these out from its own simulation, not from SQL, so an agreement means something.
# Payments stop at the last day that has orders: later ones came from a live demo, not from the history.

# CELL ********************

from decimal import Decimal

COMPLETED = "SELECT COUNT(*) FROM gold.fact_orders WHERE is_completed"
PAYMENTS = "FROM gold.fact_payments WHERE date_key <= (SELECT MAX(date_key) FROM gold.fact_orders)"
TOTALS = {
    "orders": "SELECT COUNT(*) FROM gold.fact_orders",
    "orders_quarantined": "SELECT COUNT(*) FROM quarantine.orders",
    "orders_completed": COMPLETED,
    "order_items": "SELECT COUNT(*) FROM gold.fact_order_items",
    "customers": "SELECT COUNT(*) FROM gold.dim_customer",
    "net_revenue": "SELECT COALESCE(SUM(net_amount), 0) FROM gold.fact_orders",
    "average_order_value": f"SELECT SUM(net_amount) / NULLIF(({COMPLETED}), 0) FROM gold.fact_orders",
    "late_delivery_share": f"SELECT COUNT_IF(delivery_result = 'Late') / NULLIF(({COMPLETED}), 0) FROM gold.fact_orders",
    "repeat_rate_30d": "SELECT AVG(repeated_within_30d) FROM gold.fact_orders",
    "repeat_rate_30d_after_on_time": """
        SELECT AVG(repeated_within_30d) FROM gold.fact_orders WHERE delivery_result = 'On time'""",
    "repeat_rate_30d_after_late": """
        SELECT AVG(repeated_within_30d) FROM gold.fact_orders WHERE delivery_result = 'Late'""",
    "payment_attempts": f"SELECT COUNT(*) {PAYMENTS}",
    "payment_failures": f"SELECT COUNT(*) {PAYMENTS} AND NOT succeeded",
}

if expected:
    known = json.loads(expected)
    found = {name: spark.sql(query).collect()[0][0] for name, query in TOTALS.items()}
    # Counts and money must match exactly. Rates are rounded to 4 or 6 decimals in the manifest.
    tolerance = {n: Decimal("0.0001") if isinstance(known[n], float) else 0 for n in TOTALS}


    def differs(name):
        # A rate over nothing is unknown, not 0: a history under 30 days has no repeat rate.
        if found[name] is None or known[name] is None:
            return found[name] is not known[name]
        return abs(Decimal(str(found[name])) - Decimal(str(known[name]))) > tolerance[name]

    wrong = {n: f"expected {known[n]}, found {found[n]}" for n in TOTALS if differs(n)}
    by_city_month = {
        f"{r[0]}|{r[1]}": r[2]
        for r in spark.sql("""
            SELECT s.city, d.month, SUM(f.net_amount) FROM gold.fact_orders f
            JOIN gold.dim_store s ON s.store_key = f.store_key
            JOIN gold.dim_date d ON d.date_key = f.date_key
            WHERE f.is_completed GROUP BY s.city, d.month""").collect()
    }
    if by_city_month != {k: Decimal(v) for k, v in known["net_revenue_by_city_month"].items()}:
        wrong["net_revenue_by_city_month"] = "differs"
    print(f"{len(TOTALS) + 1 - len(wrong)} of {len(TOTALS) + 1} totals match the generator")
    if wrong:
        raise AssertionError(f"Totals differ from the generator: {json.dumps(wrong)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Freshness
#
# Separate from the checks above, because old data is not wrong data. Limit: 26 hours after the newest
# file's business day ended.

# CELL ********************

if check_freshness:
    age = spark.sql("""
        SELECT (UNIX_TIMESTAMP(CURRENT_TIMESTAMP())
                - UNIX_TIMESTAMP(TO_UTC_TIMESTAMP(DATE_ADD(MAX(file_date), 1), 'Asia/Kolkata'))) / 3600
        FROM bronze.orders""").collect()[0][0]
    if age is None:
        raise AssertionError("Gold is stale: bronze.orders has no dated rows, so no file has arrived")
    print(f"newest business day ended {age:.1f} hours ago")
    if age > 26:
        raise AssertionError(f"Gold is stale: the newest business day ended {age:.1f} hours ago, limit 26")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
