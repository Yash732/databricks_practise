from variables import *
import dlt
import os
from pyspark.sql.functions import col, current_timestamp, when, window
from pyspark.sql import functions as F
from pyspark.sql.types import *

SILVER_SALES_TRANSACTIONS = f"{SILVER_SCHEMA}.silver_sales_transactions"
SILVER_RETURNS_TRANSACTIONS = f"{SILVER_SCHEMA}.silver_returns_transactions"

SILVER_CUSTOMERS_CURRENT = "silver_customers_current"
SILVER_PRODUCTS_CURRENT = "silver_products_current"
SILVER_STORES_CURRENT = "silver_stores_current"

GOLD_DENORMALIZED_SALES_FACTS = f"{GOLD_SCHEMA}.denormalized_sales_facts"
GOLD_DAILY_SALES_BY_STORE = f"{GOLD_SCHEMA}.gold_daily_sales_by_store"
GOLD_PRODUCT_PERFORMANCE = f"{GOLD_SCHEMA}.gold_product_performance"
GOLD_CUSTOMER_LIFETIME_VALUE = f"{GOLD_SCHEMA}.gold_customer_lifetime_value"

# -----------------------------------------
# 03 GOLD: Denormalized Analytics and Aggregates
# -----------------------------------------

@dlt.table(
    name = GOLD_DENORMALIZED_SALES_FACTS,
    comment = "gold table joining different dimension data(customers, products and stores) with sales."
)

def gold_denormalized_sales_facts():
    sales_df = spark.readStream.table(SILVER_SALES_TRANSACTIONS)\

    customers_df = spark.table(SILVER_CUSTOMERS_CURRENT)\
    .withColumnRenamed("name", "customer_name")\
    .withColumnRenamed("phone_numer", "customer_phone_number")\
    .drop("__START_AT", "__END_AT")
    
    products_df = spark.table(SILVER_PRODUCTS_CURRENT)\
    .withColumnRenamed("name", "product_name")\
    .drop("__START_AT","__END_AT")
    
    stores_df = spark.table(SILVER_STORES_CURRENT)\
    .withColumnRenamed("name", "store_name")\
    .withColumnRenamed("address", "store_address")\
    .withColumnRenamed("phone_number", "store_phone_number")\
    .drop("__START_AT", "__END_AT")
    df = (
        sales_df.join(customers_df, on= "customer_id", how = "left")\
        .join(products_df, on= "product_id", how = "left")\
        .join(stores_df, on= "store_id", how = "left")
    )
    
    return df

@dlt.table(
    name = GOLD_DAILY_SALES_BY_STORE,
    comment = "gold table calculating daily sales by store."
)

def gold_daily_sales_by_store():
    df = (
        spark.readStream.table(GOLD_DENORMALIZED_SALES_FACTS)\
        .groupBy(window(col("event_time"), "1 day"),"store_id","store_name")\
        .agg(
            (F.round(F.sum(col("total_amount")),2).alias("total_revenue")),
            (F.count(col("transaction_id")).alias("total_transactions")),
            (F.sum(col("quantity")).alias("total_items_sold")),
            (F.approx_count_distinct(col("customer_id")).alias("unique_customers"))
            )
        .select(
            col("window.start").alias("sale_date"),
            col("store_id"),
            col("store_name"),
            col("total_revenue"),
            col("total_transactions"),
            col("total_items_sold"),
            col("unique_customers")
        )
    )
    return df 

@dlt.table(
    name = GOLD_PRODUCT_PERFORMANCE,
    comment = "gold table calculating product performance."
)
def gold_product_performance():
    df = (
        spark.readStream.table(GOLD_DENORMALIZED_SALES_FACTS)\
            .groupBy("product_id", "product_name", "category")\
            .agg(
                (F.round(F.sum(col("total_amount")),2).alias("total_revenue")),
                (F.round(F.sum(col("quantity")),2).alias("total_quantity_sold")),
                (F.count(col("transaction_id")).alias("total_orders"))
            )
    )
    return df


@dlt.table(
    name = GOLD_CUSTOMER_LIFETIME_VALUE,
    comment = "gold table calculating customer lifetime value."
)
def gold_customer_lifetime_value():
    df = (
        spark.readStream.table(GOLD_DENORMALIZED_SALES_FACTS)\
            .groupBy("customer_id", "customer_name")\
            .agg(
                (F.round(F.sum(col("total_amount")),2).alias("total_spend")),
                (F.count(col("transaction_id")).alias("total_orders")),
                (F.min(col("event_time")).cast("date").alias("first_purchase_date")),
                (F.max(col("event_time")).cast("date").alias("last_purchase_date")),
                (F.round(F.avg(col("total_amount")),2).alias("avg_order_value")),
            )
            .select(
                col("customer_id"),
                col("customer_name"),
                col("total_spend"),
                col("total_orders"),
                col("first_purchase_date"),
                col("last_purchase_date"),
                col("avg_order_value"),   
            )
    )
    return df
