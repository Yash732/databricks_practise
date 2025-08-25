from variables import *
import dlt
import os
from pyspark.sql.functions import col, current_timestamp, when
from pyspark.sql import functions as F
from pyspark.sql.types import *
# Import other required packages

# -----------------------------------------
# All table names
# -----------------------------------------

BRONZE_SALES = f"{BRONZE_SCHEMA}.bronze_sales"
BRONZE_CUSTOMERS = f"{BRONZE_SCHEMA}.bronze_customers"
BRONZE_PRODUCTS = f"{BRONZE_SCHEMA}.bronze_products"
BRONZE_STORES = f"{BRONZE_SCHEMA}.bronze_stores"

CUSTOMERS_CLEANED_STREAM = "customers_cleaned_stream"
PRODUCTS_CLEANED_STREAM = "products_cleaned_stream"
STORES_CLEANED_STREAM = "stores_cleaned_stream"
SALES_CLEANED_STREAM = "sales_cleaned_stream"

GOLD_DENORMALIZED_SALES_FACTS = f"{GOLD_SCHEMA}.denormalized_sales_facts"
GOLD_DAILY_SALES_BY_STORE = f"{GOLD_SCHEMA}.gold_daily_sales_by_store"
GOLD_PRODUCT_PERFORMANCE = f"{GOLD_SCHEMA}.gold_product_performance"
GOLD_CUSTOMER_LIFETIME_VALUE = f"{GOLD_SCHEMA}.gold_customer_lifetime_value"

RAW_DATA_PATH = "/Volumes/apparel_store/00_landing/streaming"
# -----------------------------------------
# 01 BRONZE: Raw Layer
# -----------------------------------------
#bronze_sales table
@dlt.table(
    name = BRONZE_SALES,
    comment = "bronze_layer: sales_transactions"
)
# Fail if transaction_id is NULL (critical business rule)
@dlt.expect_or_fail("valid_transaction_id", "transaction_id IS NOT NULL")
def bronze_sales():
    df = (
        spark.readStream.format("delta")
        .option("delta.schemaEvolutionMode", "rescue")
        .load(f"{RAW_DATA_PATH}/sales")
        .select(
                F.col("transaction_id").cast("int"),
                F.col("store_id").cast("int"),
                F.col("event_time").cast("timestamp"),
                F.col("customer_id").cast("int"),
                F.col("product_id").cast("int"),
                F.col("quantity").cast("int"),
                F.col("unit_price").cast("double"),
                F.col("total_amount").cast("float"),
                F.col("payment_method").cast("string"),
                F.col("discount_applied").cast("float"),
                F.col("tax_amount").cast("float")
        )
        # .withColumn("transaction_id",col("transaction_id").cast(IntegerType())) -Method 2
    )
    df = (
        df.withColumn("ingest_timestamp", current_timestamp())
        .withColumn("source_file_path", col("_metadata.file_path"))
    )
    return df

@dlt.table(
    name = BRONZE_CUSTOMERS,
    comment = "bronze_layer: customers_table"
)

@dlt.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
def bronze_customers():
    df = (
        spark.readStream.format("delta")
        .option("delta.schemaEvolutionMode", "rescue")
        .load(f"{RAW_DATA_PATH}/customers")
        .select(
                F.col("customer_id").cast("int"),
                F.col("name").cast("string"),
                F.col("email").cast("string"),
                F.col("address").cast("string"),
                F.col("join_date").cast("timestamp"),
                F.col("loyalty_points").cast("int"),
                F.col("phone_number").cast("string"),
                F.col("age").cast("int"),
                F.col("gender").cast("string"),
                F.col("last_update_time").cast("timestamp")
        )
    )
    df = (
        df.withColumn("ingest_timestamp", current_timestamp())
        .withColumn("source_file_path", col("_metadata.file_path"))
    )
    return df


@dlt.table(
    name = BRONZE_PRODUCTS,
    comment = "bronze_layer: products_table"
)

@dlt.expect_or_fail("valid_product_id", "product_id IS NOT NULL")
def bronze_products():
    df = (
        spark.readStream.format("delta")
        .option("delta.schemaEvolutionMode", "rescue")
        .load(f"{RAW_DATA_PATH}/items")
        .select(
            F.col("product_id").cast("int"),
            F.col("name").cast("string"),
            F.col("category").cast("string"),
            F.col("brand").cast("string"),
            F.col("price").cast("double"),
            F.col("stock_quantity").cast("int"),
            F.col("size").cast("string"),
            F.col("color").cast("string"),
            F.col("description").cast("string"),
            F.col("last_update_time").cast("timestamp")
        )
    )
    df = (
        df.withColumn("ingest_timestamp", current_timestamp())
        .withColumn("source_file_path", col("_metadata.file_path"))
    )
    return df

@dlt.table(
    name = BRONZE_STORES,
    comment = "bronze_layer: stores_table"
)

@dlt.expect_or_fail("valid_store_id", "store_id IS NOT NULL")
def bronze_stores():
    df = (
        spark.readStream.format("delta")
        .option("delta.schemaEvolutionMode", "rescue")
        .load(f"{RAW_DATA_PATH}/stores")
        .select(
            F.col("store_id").cast("int"),
            F.col("name").cast("string"),
            F.col("address").cast("string"),
            F.col("manager").cast("string"),
            F.col("open_date").cast("timestamp"),
            F.col("status").cast("string"),
            F.col("phone_number").cast("string"),
            F.col("last_update_time").cast("timestamp")
        )
    )
    df = (
        df.withColumn("ingest_timestamp", current_timestamp())
        .withColumn("source_file_path", col("_metadata.file_path"))
    )
    return df

# -----------------------------------------
# 02A SILVER: Cleaned Streams (Intermediate Views)
# -----------------------------------------
@dlt.view(
    name= CUSTOMERS_CLEANED_STREAM,
    comment="QC for customers stream"
)
@dlt.expect_or_drop(
    "valid_customer_id","customer_id IS NOT NULL"
)
@dlt.expect_all(
    {
        "valid_email": "email IS NULL OR email LIKE '%@%.%'",
        "valid_age_range": "age BETWEEN 18 AND 100",
        "non_negative_loyalty_points": "loyalty_points >=0",
        "valid_gender": "gender IN ('Male', 'Female', 'Other')"
        }
    )
def customers_cleaned_view():
    df = (
        spark.readStream.table(BRONZE_CUSTOMERS)
    )
    return df

@dlt.view(
    name= PRODUCTS_CLEANED_STREAM,
    comment="QC for products stream"
)
@dlt.expect_all_or_drop(
   { 
    "valid_product_id":"product_id IS NOT NULL",
    "valid_price_range": "price BETWEEN 0 AND 10000"
    }
)
@dlt.expect_all(
    {
        "valid_stock_quantity": "stock_quantity >=0",
        "valid_category": "category IN ('Casual Wear', 'Formal Wear', 'Sportswear', 'Accessories', 'Footwear')",
        "valid_brand": "brand IS NOT NULL"
        }
    )
def products_cleaned_view():
    df = (
        spark.readStream.table(BRONZE_PRODUCTS)
    )
    return df

@dlt.view(
    name= STORES_CLEANED_STREAM,
    comment="QC for stores stream"
)
@dlt.expect_or_drop(
    "valid_store_id","store_id IS NOT NULL"
)
@dlt.expect_all(
    {
        "valid_manager": "manager IS NOT NULL ",
        "valid_status": "status IN ('Open', 'Under Renovation')"
        }
    )
def stores_cleaned_view():
    df = (
        spark.readStream.table(BRONZE_STORES)
        .withColumn(
            "manager", when(col("manager").isNull(), "Unknown").otherwise(col("manager"))
        )
    )
    return df

@dlt.view(
    name= SALES_CLEANED_STREAM,
    comment="QC for sales stream"
)
@dlt.expect_all(
    {
        "valid_payment_method": "payment_method IN ('Cash', 'Credit Card', 'Debit Card', 'Mobile Pay', 'Gift Card')",
        "valid_discount_applied": "discount_applied >=0"
        }
    )
def sales_cleaned_view():
    df = (
        spark.readStream.table(BRONZE_SALES)
        .withColumn("date", col("event_time").cast('date'))
        .withWatermark("event_time", "10 minutes")
    )
    return df


# -----------------------------------------
# 03 GOLD: Denormalized Analytics and Aggregates
# -----------------------------------------
