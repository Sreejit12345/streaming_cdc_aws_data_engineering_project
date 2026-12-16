# THis is the next layer and is responsible to flatten out the nested json , and load to a query ready delta table.

# Delta JAR is already present in EMR Serverless, we just need to configure spark catalog to point to glue catalog. We also need to specify jar in spark submit.

# https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/metastore-config.html
#https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/using-delta-lake.html

# Remeber this layer is NOT a current table, its supposed to be a changelog table- similar to batch DE bronze layer, it should contain all delta operations


from pyspark.sql import functions as F
from pyspark.conf import SparkConf
from pyspark.sql import SparkSession
from pyspark.sql.types import *
import argparse
from schema_bronze import * # This is uploaded as .py file in spark subnut throgh github actions

parser = argparse.ArgumentParser()
parser.add_argument("--srctablename", required=True)
parser.add_argument("--tgttablename", required=True)
parser.add_argument("--databasename", required=True)
parser.add_argument("--bucketname", required=True)
args = parser.parse_args()


conf = SparkConf()

# enable delta specific behavior and commands for spark
conf.set(
    'spark.sql.extensions',
    'io.delta.sql.DeltaSparkSessionExtension'
)

#replace sparks native catalog with delta aware behavior
conf.set(
    'spark.sql.catalog.spark_catalog',
    'org.apache.spark.sql.delta.catalog.DeltaCatalog'
)

#transaction safety
conf.set(
    'spark.delta.logStore.class',
    'org.apache.spark.sql.delta.storage.S3SingleDriverLogStore'
)

# This also sets glue catalog as hive metastore.
conf.set("spark.sql.catalogImplementation", "hive")
conf.set(
    'spark.hadoop.hive.metastore.client.factory.class',
    'com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory'
)

spark = (
    SparkSession.builder.appName(f"bronze")
    .config(conf=conf)
    .enableHiveSupport()
    .getOrCreate()
)


#If the schema for a Delta Lake table changes after a streaming read begins against the table, the query fails. 
# For most schema changes, you can restart the stream to resolve schema mismatch and continue processing.

# structured Streaming only accepts append inputs and throws an exception if any modifications occur on the source Delta Lake table. 
# For example, if an UPDATE, DELETE, MERGE INTO, or OVERWRITE operation modifies a source Delta Lake table that is read by a streaming query, 
# the stream fails with an error.
# https://docs.databricks.com/gcp/en/structured-streaming/delta-lake#example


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


idf=spark.readStream.option("skipChangeCommits", "true").schema(outer_schema).\
    table(f"spark_catalog.{args.databasename}.{args.srctablename}") # this uses the outer table schema.


idf=idf.select( (F.from_json(F.col("value"),value_schema_lv1)).alias("value_struct"), #this converts entire value to struct
           "topic","partition","offset","timestamp","year","month","day","hour","minute")

idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute",
               "value_struct.payload.*") #extract payload only, and convert that to columns


idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute",
               "before","after","op")

# Now we need table spcific schemas to parse


# remove from last _, as that is brnach name, to lookup schemas

table_name=args.srctablename
tbl_arr=table_name.split('_')
last_length=len(tbl_arr[-1])
schema_key= table_name[:len(table_name)-last_length-1]


value_schema_lvl2=schema_registry[schema_key]

table_specifc_ddl=ddl=value_schema_lvl2.toDDL()

# we use same schema to parse before and after fields
idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute",
               (F.when(F.col("after").isNull(),F.lit('delete')).\
               when(F.col("before").isNull(),F.lit('insert')).\
                when( F.col("before").isNotNull() & F.col("after").isNotNull(),F.lit('update')).\
                otherwise(F.lit('unknown'))).alias('delta_type'),"op","before","after")


idf=idf.withColumn("data",
                   F.when(F.col('delta_type')==F.lit("delete"),F.from_json(F.col('before'),value_schema_lvl2)).\
                   when(F.col('delta_type')==F.lit("update"),F.from_json(F.col('after'),value_schema_lvl2)).\
                   when(F.col('delta_type')==F.lit("insert"),F.from_json(F.col('after'),value_schema_lvl2)).\
                   otherwise(F.lit(None))
                   )

idf=idf.select("topic","partition","offset","timestamp","year","month","day","hour","minute"," op","delta_type","data.*") # select columns from struct

idf=idf.withColumn(
    "order_date",
    F.date_format(
        F.date_add(F.lit("1970-01-01").cast("date"), F.col("order_date").cast("int")),
        "yyyy-MM-dd",
    ),
)
#debezium has dates formatted as number of days from 1970-01-01 so we add the int to 1970-01-01, to get actual date


# Glue database already created by cloudformation as part of infra.
# generated always as doc: https://docs.databricks.com/aws/en/tables/features/generated-columns
spark.sql(f"""
CREATE TABLE IF NOT EXISTS `spark_catalog`.`{args.databasename}`.`{args.tgttablename}` (
    `topic` STRING,
    `partition` INT,
    `offset` BIGINT,
    `timestamp` TIMESTAMP,
    `year` INT ,
    `month` INT ,
    `day` INT ,
    `hour` INT ,
    `minute` INT ,
    `op` STRING,
    `delta_type` STRING,
    {table_specifc_ddl}
)
USING DELTA
PARTITIONED BY (`year`, `month`, `day`, `hour`, `minute`)
""") #location is inferred from the glue database URI.
# We add the table specific columns from ddl



checkpoint_location=f's3://{args.bucketname}/checkpoints/{args.tgttablename}'

query=(
idf.writeStream.format("delta").outputMode("append")\
.option("checkpointLocation", checkpoint_location).toTable(f"spark_catalog.{args.databasename}.{args.tgttablename}")
)

query.awaitTermination()