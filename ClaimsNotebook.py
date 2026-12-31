# Databricks notebook source
# Run inside a Databricks Git folder containing claims.py.
# Use a dedicated writable sandbox schema. Never point at production.
from claims import SCHEMA, SAMPLE, refine, totals
import re
dbutils.widgets.text('catalog', 'main')
dbutils.widgets.text('schema', 'claims_demo')
catalog, schema = [dbutils.widgets.get(k) for k in ('catalog','schema')]
assert all(re.fullmatch('[A-Za-z_][A-Za-z_0-9]*', s) for s in (catalog,schema))
assert schema.startswith('claims_demo')
prefix = f'{catalog}.{schema}.fde_claims_'

# COMMAND ----------
# Append the sample again on replay, keeping the full raw evidence.
raw = spark.createDataFrame(SAMPLE, SCHEMA)
raw.write.format('delta').mode('append').saveAsTable(prefix+'bronze')

# COMMAND ----------
silver, bad = refine(spark.table(prefix+'bronze'))
bad.write.format('delta').mode('overwrite').saveAsTable(prefix+'quarantine')
silver.write.format('delta').mode('overwrite').saveAsTable(prefix+'silver')

# COMMAND ----------
gold = totals(spark.table(prefix+'silver'))
gold.write.format('delta').mode('overwrite').saveAsTable(prefix+'gold')
display(spark.table(prefix+'gold').orderBy('product'))
display(spark.table(prefix+'quarantine').groupBy('reason').count())
