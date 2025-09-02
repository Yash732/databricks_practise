from variables import *
import dlt
import os
from pyspark.sql.functions import col, current_timestamp, when,abs
from pyspark.sql import functions as F
from pyspark.sql.types import *

CUSTOMERS_CLEANED_STREAM = "customers_cleaned_stream"
PRODUCTS_CLEANED_STREAM = "products_cleaned_stream"
STORES_CLEANED_STREAM = "stores_cleaned_stream"
SALES_CLEANED_STREAM = "sales_cleaned_stream"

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

# target table
dlt.create_streaming_table(
    name = SILVER_CUSTOMERS,
    comment = "silver table cdc: customers"
)
# Auto CDC flow for SCD type 2
dlt.create_auto_cdc_flow(
    target = SILVER_CUSTOMERS,
    source = CUSTOMERS_CLEANED_STREAM,
    keys = ["customer_id"],
    sequence_by = "last_update_time",
    track_history_column_list= ['name', 'email', 'address', 'phone_number', 'gender'],
    except_column_list = ['last_update_time', 'ingest_timestamp', 'source_file_path'],
    ignore_null_updates = True,
    stored_as_scd_type = 2
)

dlt.create_streaming_table(
    name = SILVER_STORES,
    comment = "silver table cdc: stores"
)

dlt.create_auto_cdc_flow(
    target = SILVER_STORES,
    source = STORES_CLEANED_STREAM,
    keys = ["store_id"],
    sequence_by = 'last_update_time',
    track_history_column_list = ['name', 'address', 'manager','status'],
    ignore_null_updates = True,
    except_column_list = ['last_update_time','ingest_timestamp', 'source_file_path'],
    stored_as_scd_type = 2
)

dlt.create_streaming_table(
    name = SILVER_PRODUCTS,
    comment = "silver table cdc: products "
)

dlt.create_auto_cdc_flow(
    target = SILVER_PRODUCTS,
    source = PRODUCTS_CLEANED_STREAM,
    keys = ["product_id"],
    sequence_by = "last_update_time",
    track_history_column_list = ['name', 'category', 'brand', 'price', 'description', 'color', 'size'],
    ignore_null_updates = True,
    except_column_list = ["last_update_time", "ingest_timestamp", "source_file_path"] ,
    stored_as_scd_type = 2
)

# -----------------------------------------
# 02C SILVER: Current State Views for Dimension Lookup
# (using __END_AT IS NULL for current, since create_auto_cdc_flow does not use _dlt_current)
# -----------------------------------------
@dlt.create_table(
    name = SILVER_SALES_TRANSACTIONS,
    comment = "silver table: sales transactions"
)
@dlt.expect_all_or_drop(
    {
        "valid_discount_applied": "discount_applied >= 0",
        "valid_store_id": "store_id IS NOT NULL",
        "valid_customer_id": "customer_id IS NOT NULL",
        "valid_product_id": "product_id is NOT NULL"
    }
)

def silver_sales_transcations():
    df = (
        spark.readStream.table(SALES_CLEANED_STREAM)
        .filter(col("quantity")>0)
    )
    return df

@dlt.create_table(
    name = SILVER_RETURNS_TRANSACTIONS,
    comment = "silver table: sales returns transactions"
)
@dlt.expect_all_or_drop(
    {
        "valid_discount_applied": "discount_applied >= 0",
        "valid_store_id": "store_id IS NOT NULL",
        "valid_customer_id": "customer_id IS NOT NULL",
        "valid_product_id": "product_id is NOT NULL"
    }
)
def silver_returns_transcations():
    df = (
        spark.readStream.table(SALES_CLEANED_STREAM)
        .filter(col("quantity")<0)
        .withColumn("returned_quantity", abs(col("quantity")))
        .withColumn("returned_amount", abs(col("total_amount")))
    )
    df = df.drop("quantity", "total_amount")
    return df

@dlt.view(
    name = SILVER_CUSTOMERS_CURRENT,
    comment = "current state view for current customers"
)
def silver_customers_current():
    df = (
        spark.read.table(SILVER_CUSTOMERS)
                        .filter(col("__END_AT").isNull())
    )
    return df

@dlt.view(
    name = SILVER_PRODUCTS_CURRENT,
    comment = "current state view for current products"
)
def silver_products_current():
    df = (
    spark.read.table(SILVER_PRODUCTS)
                    .filter(col("__END_AT").isNull())
    )
    return df

@dlt.view(
    name = SILVER_STORES_CURRENT,
    comment = "current state view for current stores"
)
def silver_stores_current():
    df = (
    spark.read.table(SILVER_STORES)
                    .filter(col("__END_AT").isNull())
    )
    return df

