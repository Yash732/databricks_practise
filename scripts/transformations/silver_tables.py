from variables import *
import dlt
import os
from pyspark.sql.functions import col, current_timestamp, when
from pyspark.sql import functions as F
from pyspark.sql.types import *

SILVER_CUSTOMERS = f"{SILVER_SCHEMA}.silver_customers"
SILVER_PRODUCTS = f"{SILVER_SCHEMA}.silver_products"
SILVER_STORES = f"{SILVER_SCHEMA}.silver_stores"
SILVER_SALES_TRANSACTIONS = f"{SILVER_SCHEMA}.silver_sales_transactions"
SILVER_RETURNS_TRANSACTIONS = f"{SILVER_SCHEMA}.silver_returns_transactions"

SILVER_CUSTOMERS_CURRENT = "silver_customers_current"
SILVER_PRODUCTS_CURRENT = "silver_products_current"
SILVER_STORES_CURRENT = "silver_stores_current"



# -----------------------------------------
# 02B SILVER: Materialized SCD2 Business Dimension Tables
# (using create_auto_cdc_flow)
# -----------------------------------------



# -----------------------------------------
# 02C SILVER: Current State Views for Dimension Lookup
# (using __END_AT IS NULL for current, since create_auto_cdc_flow does not use _dlt_current)
# -----------------------------------------
