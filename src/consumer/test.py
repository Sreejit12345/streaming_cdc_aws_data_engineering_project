# Test to see if flattenning works. Run this locally with dummy data from debezium


from pyspark.sql import functions as F
from pyspark.conf import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from schema_bronze import *


spark = (
    SparkSession.builder.appName(f"bronze")
    .enableHiveSupport()
    .getOrCreate()
)


# Just outer layer, that is columns of the source delta table. Will be same irrespective of table
outer_schema=StructType([StructField('key',StringType()),
                        StructField('value',StringType()),
                        StructField('topic',StringType()),
                        StructField('partition',IntegerType()),
                        StructField('offset',LongType()),
                        StructField('timestamp',TimestampType()),
                        StructField('year',IntegerType()),
                        StructField('month',IntegerType()),
                        StructField('day',IntegerType()),
                        StructField('hour',IntegerType()),
                        StructField('minute',IntegerType())
                        ])

# Parsing the value column in delta table, just the outer layer. Will be same irrespective of table
value_schema_lv1=StructType([StructField('schema',StringType()),
                         StructField('payload',StructType([
                             StructField('before',StringType()),
                             StructField('after',StringType()) ,
                              StructField('source',StringType()) ,
                              StructField('transaction',StringType()) ,
                                StructField('op',StringType()) ,
                                StructField('ts_ms',LongType()),
                                StructField('ts_us',LongType()),
                                StructField('ts_ns',LongType()),
                         ])),  
                         ])



key_str = """{
  "schema": {
    "type": "struct",
    "fields": [
      {
        "type": "int32",
        "optional": false,
        "field": "order_id"
      }
    ],
    "optional": false,
    "name": "cdc.ecommerce.orders.Key"
  },
  "payload": {
    "order_id": 17
  }
}"""


value_str = """
{
  "schema": {
    "type": "struct",
    "fields": [
      {
        "type": "struct",
        "fields": [
          {
            "type": "int32",
            "optional": false,
            "field": "order_id"
          },
          {
            "type": "string",
            "optional": true,
            "field": "customer_name"
          },
          {
            "type": "string",
            "optional": true,
            "field": "customer_email"
          },
          {
            "type": "string",
            "optional": true,
            "field": "product_name"
          },
          {
            "type": "int32",
            "optional": true,
            "field": "quantity"
          },
          {
            "type": "double",
            "optional": true,
            "field": "unit_price"
          },
          {
            "type": "double",
            "optional": true,
            "field": "total_amount"
          },
          {
            "type": "string",
            "optional": true,
            "field": "payment_method"
          },
          {
            "type": "string",
            "optional": true,
            "field": "shipping_city"
          },
          {
            "type": "string",
            "optional": true,
            "field": "status"
          },
          {
            "type": "int32",
            "optional": true,
            "name": "io.debezium.time.Date",
            "version": 1,
            "field": "order_date"
          },
          {
            "type": "string",
            "optional": true,
            "name": "io.debezium.time.ZonedTimestamp",
            "version": 1,
            "field": "create_ts"
          },
          {
            "type": "string",
            "optional": true,
            "name": "io.debezium.time.ZonedTimestamp",
            "version": 1,
            "field": "update_ts"
          }
        ],
        "optional": true,
        "name": "cdc.ecommerce.orders.Value",
        "field": "before"
      },
      {
        "type": "struct",
        "fields": [
          {
            "type": "int32",
            "optional": false,
            "field": "order_id"
          },
          {
            "type": "string",
            "optional": true,
            "field": "customer_name"
          },
          {
            "type": "string",
            "optional": true,
            "field": "customer_email"
          },
          {
            "type": "string",
            "optional": true,
            "field": "product_name"
          },
          {
            "type": "int32",
            "optional": true,
            "field": "quantity"
          },
          {
            "type": "double",
            "optional": true,
            "field": "unit_price"
          },
          {
            "type": "double",
            "optional": true,
            "field": "total_amount"
          },
          {
            "type": "string",
            "optional": true,
            "field": "payment_method"
          },
          {
            "type": "string",
            "optional": true,
            "field": "shipping_city"
          },
          {
            "type": "string",
            "optional": true,
            "field": "status"
          },
          {
            "type": "int32",
            "optional": true,
            "name": "io.debezium.time.Date",
            "version": 1,
            "field": "order_date"
          },
          {
            "type": "string",
            "optional": true,
            "name": "io.debezium.time.ZonedTimestamp",
            "version": 1,
            "field": "create_ts"
          },
          {
            "type": "string",
            "optional": true,
            "name": "io.debezium.time.ZonedTimestamp",
            "version": 1,
            "field": "update_ts"
          }
        ],
        "optional": true,
        "name": "cdc.ecommerce.orders.Value",
        "field": "after"
      },
      {
        "type": "struct",
        "fields": [
          {
            "type": "string",
            "optional": false,
            "field": "version"
          },
          {
            "type": "string",
            "optional": false,
            "field": "connector"
          },
          {
            "type": "string",
            "optional": false,
            "field": "name"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "ts_ms"
          },
          {
            "type": "string",
            "optional": true,
            "name": "io.debezium.data.Enum",
            "version": 1,
            "parameters": {
              "allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"
            },
            "default": "false",
            "field": "snapshot"
          },
          {
            "type": "string",
            "optional": false,
            "field": "db"
          },
          {
            "type": "string",
            "optional": true,
            "field": "sequence"
          },
          {
            "type": "int64",
            "optional": true,
            "field": "ts_us"
          },
          {
            "type": "int64",
            "optional": true,
            "field": "ts_ns"
          },
          {
            "type": "string",
            "optional": true,
            "field": "table"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "server_id"
          },
          {
            "type": "string",
            "optional": true,
            "field": "gtid"
          },
          {
            "type": "string",
            "optional": false,
            "field": "file"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "pos"
          },
          {
            "type": "int32",
            "optional": false,
            "field": "row"
          },
          {
            "type": "int64",
            "optional": true,
            "field": "thread"
          },
          {
            "type": "string",
            "optional": true,
            "field": "query"
          }
        ],
        "optional": false,
        "name": "io.debezium.connector.mysql.Source",
        "version": 1,
        "field": "source"
      },
      {
        "type": "struct",
        "fields": [
          {
            "type": "string",
            "optional": false,
            "field": "id"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "total_order"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "data_collection_order"
          }
        ],
        "optional": true,
        "name": "event.block",
        "version": 1,
        "field": "transaction"
      },
      {
        "type": "string",
        "optional": false,
        "field": "op"
      },
      {
        "type": "int64",
        "optional": true,
        "field": "ts_ms"
      },
      {
        "type": "int64",
        "optional": true,
        "field": "ts_us"
      },
      {
        "type": "int64",
        "optional": true,
        "field": "ts_ns"
      }
    ],
    "optional": false,
    "name": "cdc.ecommerce.orders.Envelope",
    "version": 2
  },
  "payload": {
    "before": {
      "order_id": 17,
      "customer_name": "John Parker",
      "customer_email": "smithbreanna@example.org",
      "product_name": "Up-sized attitude-oriented toolset",
      "quantity": 23,
      "unit_price": 712,
      "total_amount": 16376,
      "payment_method": "CARD",
      "shipping_city": "Lake Annettemouth",
      "status": "PLACED",
      "order_date": 4226,
      "create_ts": "2026-12-11T07:23:50Z",
      "update_ts": "2026-12-11T07:23:50Z"
    },
    "after": {
      "order_id": 17,
      "customer_name": "John Parker",
      "customer_email": "smithbreanna@example.org",
      "product_name": "Up-sized attitude-oriented toolset",
      "quantity": 23,
      "unit_price": 712,
      "total_amount": 16376,
      "payment_method": "CARD",
      "shipping_city": "Lake Annettemouth",
      "status": "DELIVERED",
      "order_date": 4226,
      "create_ts": "2026-12-11T07:23:50Z",
      "update_ts": "2026-12-11T08:49:21Z"
    },
    "source": {
      "version": "3.2.6-4",
      "connector": "mysql",
      "name": "cdc",
      "ts_ms": 1796978961000,
      "snapshot": "false",
      "db": "ecommerce",
      "sequence": null,
      "ts_us": 1796978961000000,
      "ts_ns": 1796978961000000000,
      "table": "orders",
      "server_id": 1994609690,
      "gtid": null,
      "file": "mysql-bin-changelog.000059",
      "pos": 2875,
      "row": 0,
      "thread": 150,
      "query": null
    },
    "transaction": null,
    "op": "u",
    "ts_ms": 1796978961573,
    "ts_us": 1796978961573196,
    "ts_ns": 1796978961573196000
  }
}
"""

# Substitued the key and value from debezium to test data.


# This is the outermost schema from df
schema = StructType([
    StructField("key", StringType(), True),
    StructField("value", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("day", IntegerType(), True),
    StructField("hour", IntegerType(), True),
    StructField("minute", IntegerType(), True),
])

idf = (
    spark.createDataFrame(
        [(key_str, value_str, "cdc_Ecom", 1, 100, None, None, None, None, None, None)],
        schema=schema,
    )
    .withColumn("timestamp", F.to_timestamp(F.lit("2026-12-11T08:49:21Z")))
    .withColumn("year", F.year("timestamp"))
    .withColumn("month", F.month("timestamp"))
    .withColumn("day", F.dayofmonth("timestamp"))
    .withColumn("hour", F.hour("timestamp"))
    .withColumn("minute", F.minute("timestamp"))
) # mimicks delta table from raw layer.


idf=idf.select( (F.from_json(F.col("value"),value_schema_lv1)).alias("value_struct"), #this converts entire value to struct
           "topic","partition","offset","timestamp","year","month","day","hour","minute")


idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute",
               "value_struct.payload.*") #extract payload only, and convert that to columns

idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute",
               "before","after","op") # at this stage before/after are still json strings

# Now we need table spcific schemas to parse

# remove from last _, as that is brnach name, to lookup schemas

table_name="ecommerce_orders_cdc_raw_main"
tbl_arr=table_name.split('_')
last_length=len(tbl_arr[-1])
schema_key= table_name[:len(table_name)-last_length-1]
print(schema_key)


value_schema_lvl2=schema_registry[schema_key]

ddl=value_schema_lvl2.toDDL()
print(ddl)


# we use same schema for before and after
idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute",
               (F.when(F.col("after").isNull(),F.lit('delete')).\
               when(F.col("before").isNull(),F.lit('insert')).\
                when( F.col("before").isNotNull() & F.col("after").isNotNull(),F.lit('update')).\
                otherwise(F.lit('unknown'))).alias('delta_type'),"op","before","after")

# Parse the json string, in before/after
idf=idf.withColumn("data",
                   F.when(F.col('delta_type')==F.lit("delete"),F.from_json(F.col('before'),value_schema_lvl2)).\
                   when(F.col('delta_type')==F.lit("update"),F.from_json(F.col('after'),value_schema_lvl2)).\
                   when(F.col('delta_type')==F.lit("insert"),F.from_json(F.col('after'),value_schema_lvl2)).\
                   otherwise(F.lit(None))
                   )

idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute","op","delta_type","data.*") # select columns from struct


idf.printSchema()

"""

From order_id onwards are the actual columns:

root
 |-- topic: string (nullable = true)
 |-- partition: integer (nullable = true)
 |-- offset: long (nullable = true)
 |-- timestamp: timestamp (nullable = true)
 |-- year: integer (nullable = true)
 |-- month: integer (nullable = true)
 |-- day: integer (nullable = true)
 |-- hour: integer (nullable = true)
 |-- minute: integer (nullable = true)
 |-- op: string (nullable = true)
 |-- delta_type: string (nullable = false)
 |-- order_id: integer (nullable = true)
 |-- customer_name: string (nullable = true)
 |-- customer_email: string (nullable = true)
 |-- product_name: string (nullable = true)
 |-- quantity: integer (nullable = true)
 |-- unit_price: double (nullable = true)
 |-- total_amount: double (nullable = true)
 |-- payment_method: string (nullable = true)
 |-- shipping_city: string (nullable = true)
 |-- status: string (nullable = true)
 |-- order_date: date (nullable = true)
 |-- create_ts: timestamp (nullable = true)
 |-- update_ts: timestamp (nullable = true)

"""

