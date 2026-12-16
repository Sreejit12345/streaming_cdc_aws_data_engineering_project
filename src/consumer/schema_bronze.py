# Local schema registry

from pyspark.sql.types import *


ecommerce_orders_cdc_raw_schema=StructType([
    StructField("order_id", IntegerType(), nullable=True),
    StructField("customer_name", StringType(), nullable=True),
    StructField("customer_email", StringType(), nullable=True),
    StructField("product_name", StringType(), nullable=True),
    StructField("quantity", IntegerType(), nullable=True),
    StructField("unit_price", DoubleType(), nullable=True),
    StructField("total_amount", DoubleType(), nullable=True),
    StructField("payment_method", StringType(), nullable=True),
    StructField("shipping_city", StringType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("order_date", StringType(), nullable=True),
    StructField("create_ts", TimestampType(), nullable=True),
    StructField("update_ts", TimestampType(), nullable=True),
])


schema_registry={'ecommerce_orders_cdc_raw':ecommerce_orders_cdc_raw_schema}