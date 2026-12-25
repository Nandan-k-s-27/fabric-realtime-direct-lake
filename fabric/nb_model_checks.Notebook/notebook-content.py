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

# # Semantic model tests
#
# Refreshes the model, runs the Best Practice Analyzer, asks DAX questions with known answers and checks
# that row-level security denies by default. A notebook does this because the REST API for DAX queries does
# not accept a service principal when the model has row-level security.

# CELL ********************

%pip install -q semantic-link-labs==0.19.0

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

# JSON text with the generator's own totals, from manifest.json. Empty: only the other tests run.
expected = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from decimal import Decimal

import pandas as pd
import sempy.fabric as fabric
import sempy_labs as labs
import sempy_labs._icons as icons

MODEL = "sm_operations"
problems = []

# For Direct Lake a refresh only points the model at the newest Delta files.
labs.refresh_semantic_model(MODEL)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Best practices
#
# Error-level findings fail the run. The others are printed for the reviewer.

# CELL ********************

findings = labs.run_model_bpa(MODEL, return_dataframe=True)
findings["Severity"] = findings["Severity"].replace(icons.severity_mapping)
print(findings.groupby(["Severity", "Rule Name"]).size().to_string())
errors = findings[findings["Severity"] == "Error"]
problems += [f"BPA: {r['Rule Name']}: {r['Object Name']}" for _, r in errors.iterrows()]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## DAX with known answers

# CELL ********************

QUERIES = {
    "net_revenue": "[Net Revenue]",
    "average_order_value": "[Average Order Value]",
    "late_delivery_share": "[Late Delivery %]",
    "repeat_rate_30d": "[Repeat Rate 30d]",
    "repeat_rate_30d_after_late": """CALCULATE([Repeat Rate 30d], Orders[Delivery Result] = "Late")""",
}


def ask(expression, **identity):
    return fabric.evaluate_dax(MODEL, f'EVALUATE ROW("answer", {expression})', **identity).iloc[0, 0]


if expected:
    known = json.loads(expected)
    for name, expression in QUERIES.items():
        answer = ask(expression)
        # The model shows blank where the manifest has null (a rate over nothing) or 0 (no orders).
        wanted = None if known[name] is None else Decimal(str(known[name]))
        if pd.isna(answer) or wanted is None:
            if wanted or not pd.isna(answer):
                problems.append(f"DAX {name}: expected {known[name]}, found {answer}")
            continue
        # Rates are rounded to 4 or 6 decimals in the manifest.
        if abs(Decimal(str(answer)) - wanted) > Decimal("0.001"):
            problems.append(f"DAX {name}: expected {known[name]}, found {answer}")
    rows = fabric.evaluate_dax(MODEL, """
        EVALUATE SUMMARIZECOLUMNS(Store[City], 'Date'[Month], "net", [Net Revenue])""")
    found = {
        f"{city}|{month}": Decimal(str(net)).quantize(Decimal("0.01"))
        for city, month, net in rows.itertuples(index=False)
        if not pd.isna(net)
    }
    wanted = {k: Decimal(v).quantize(Decimal("0.01")) for k, v in known["net_revenue_by_city_month"].items()}
    # A city and month without completed orders is 0 in the model and absent in the manifest.
    if {k: v for k, v in found.items() if v} != wanted:
        problems.append("DAX net revenue by city and month differs from the generator")

# DirectQuery smoke test: refresh_semantic_model only updates Direct Lake framing.
for live_table in ("Live Payments", "Live Silent Stores"):
    try:
        fabric.evaluate_dax(MODEL, f"EVALUATE TOPN(1, '{live_table}')")
    except Exception as error:
        problems.append(f"DirectQuery {live_table}: {error}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Row-level security
#
# The identity that runs this has no row in `gold.city_access`, so through the role it must see nothing.

# CELL ********************

for measure in ("[Completed Orders]", "[Payment Attempts]", "[Net Revenue]", "[Item Sales]", "[Live Attempts]"):
    seen = ask(measure, role="City Manager")
    if not pd.isna(seen):
        problems.append(f"RLS: {measure} shows {seen} to a user without any city")

# Live count measures add 0 so cards never show blank; under zero-city RLS they must be 0 or blank.
for measure in ("[Pairs In Breach]", "[Silent Store Count]"):
    seen = ask(measure, role="City Manager")
    if not (pd.isna(seen) or seen == 0):
        problems.append(f"RLS: {measure} shows {seen} to a user without any city")

if problems:
    raise AssertionError("\n".join(problems))
print("the semantic model passes")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
