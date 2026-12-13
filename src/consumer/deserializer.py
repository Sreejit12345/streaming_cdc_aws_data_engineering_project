# https://aws.amazon.com/blogs/big-data/build-a-secure-serverless-streaming-pipeline-with-amazon-msk-serverless-amazon-emr-serverless-and-iam/

# This is the raw/bronze layer so we store all attributes as string, in next layer we flatten these out.
# This helps in case of schema evolution,  this layer never fails.
# Delta JAR is already present in EMR Serverless, we just need to configure spark catalog to point to glue catalog. We also need to specify jar in spark submit.

# https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/metastore-config.html
#https://docs.aws.amazon.com/emr/latest/EMR-Serverless-UserGuide/using-delta-lake.html

# Since we read from msk kafka usin IAM we also need some jars ,these are passed by github actions cicd like this [packages param]
# The msk iam and msk jars are pulled during run-time, since we have NAT gateway enabled.

'''
  aws emr-serverless start-job-run \
              --application-id "${{ steps.get-emrapp-id.outputs.app_id }}" \
              --execution-role-arn "${{ steps.get-emr-role.outputs.emr_iam_role }}" \
              --mode "STREAMING" \
              --name "spark-cdc-deserializer" \
              --job-driver '{
                "sparkSubmit": {
                  "entryPoint": "s3://${{ steps.get-bucket-name.outputs.bucket_name }}/source_code/deserializer.py",
                  "sparkSubmitParameters": "--conf spark.executor.cores=2 --conf spark.executor.memory=5g --conf spark.driver.cores=2 --conf spark.driver.memory=5g --conf spark.executor.instances=5 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2,software.amazon.msk:aws-msk-iam-auth:2.2.0 --conf spark.jars=/usr/share/aws/delta/lib/delta-spark.jar,/usr/share/aws/delta/lib/delta-storage.jar --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
                  "entryPointArguments" : [
                    "--bootstrapservers",
                    "${{ steps.get-bootstrap-server.outputs.bootstrap_server }}",
                    "--topicname",
                    "cdc.ecommerce.orders",
                    "--tablename",
                    "ecommerce_orders_cdc_raw_${{ github.event.workflow_run.head_branch }}",
                    "--databasename",
                    "cdc_${{ github.event.workflow_run.head_branch }}",
                    "--bucketname",
                    "${{ steps.get-bucket-name.outputs.bucket_name }}"
                  ]
                      }
                  }'
'''


from pyspark.sql import SparkSession
from pyspark.conf import SparkConf
from pyspark.sql import functions as F
import argparse


parser = argparse.ArgumentParser()
parser.add_argument("--bootstrapservers", required=True)
parser.add_argument("--topicname", required=True)
parser.add_argument("--tablename", required=True)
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
    SparkSession.builder.appName(f"streaming application - {args.databasename}")
    .config(conf=conf)
    .enableHiveSupport()
    .getOrCreate()
)

#bootstrap_servers="b-1.kafkaclusterdebezium.i3pstz.c7.kafka.us-east-1.amazonaws.com:9098,b-2.kafkaclusterdebezium.i3pstz.c7.kafka.us-east-1.amazonaws.com:9098"
#topic_name="cdc.ecommerce.orders"
#table_name="ecommerce_orders_cdc_raw"
#bucket_name=""

checkpoint_location=f's3://{args.bucketname}/checkpoints/{args.tablename}'

df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.bootstrapservers).option("subscribe", args.topicname)\
.option("startingOffsets", "earliest")\
.option("kafka.security.protocol","SASL_SSL")\
.option("kafka.sasl.mechanism","AWS_MSK_IAM")\
.option("kafka.sasl.jaas.config","software.amazon.msk.auth.iam.IAMLoginModule required;")\
.option("kafka.sasl.client.callback.handler.class","software.amazon.msk.auth.iam.IAMClientCallbackHandler")\
.load()


# The key/value is encoded and we to cast to string to decode it to json. In cdc connector we mentioned
#         key.converter=org.apache.kafka.connect.json.JsonConverter
#          value.converter=org.apache.kafka.connect.json.JsonConverter

# So it does ser-de using json.




# sample value after CAST(key AS STRING). 
'''
{
    "schema": {
        "type": "struct",
        "fields": [{"type": "int32", "optional": false, "field": "order_id"}],
        "optional": false,
        "name": "cdc.ecommerce.orders.Key",
    },
    "payload": {"order_id": 17},
}

'''


# sample value after CAST(value AS STRING) for UPDATE. Note we have both before and after. op= 'u'
'''
{
    "schema": {
        "type": "struct",
        "fields": [
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "before",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "after",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "version"},
                    {"type": "string", "optional": false, "field": "connector"},
                    {"type": "string", "optional": false, "field": "name"},
                    {"type": "int64", "optional": false, "field": "ts_ms"},
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.data.Enum",
                        "version": 1,
                        "parameters": {
                            "allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"
                        },
                        "default": "false",
                        "field": "snapshot",
                    },
                    {"type": "string", "optional": false, "field": "db"},
                    {"type": "string", "optional": true, "field": "sequence"},
                    {"type": "int64", "optional": true, "field": "ts_us"},
                    {"type": "int64", "optional": true, "field": "ts_ns"},
                    {"type": "string", "optional": true, "field": "table"},
                    {"type": "int64", "optional": false, "field": "server_id"},
                    {"type": "string", "optional": true, "field": "gtid"},
                    {"type": "string", "optional": false, "field": "file"},
                    {"type": "int64", "optional": false, "field": "pos"},
                    {"type": "int32", "optional": false, "field": "row"},
                    {"type": "int64", "optional": true, "field": "thread"},
                    {"type": "string", "optional": true, "field": "query"},
                ],
                "optional": false,
                "name": "io.debezium.connector.mysql.Source",
                "version": 1,
                "field": "source",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "id"},
                    {"type": "int64", "optional": false, "field": "total_order"},
                    {
                        "type": "int64",
                        "optional": false,
                        "field": "data_collection_order",
                    },
                ],
                "optional": true,
                "name": "event.block",
                "version": 1,
                "field": "transaction",
            },
            {"type": "string", "optional": false, "field": "op"},
            {"type": "int64", "optional": true, "field": "ts_ms"},
            {"type": "int64", "optional": true, "field": "ts_us"},
            {"type": "int64", "optional": true, "field": "ts_ns"},
        ],
        "optional": false,
        "name": "cdc.ecommerce.orders.Envelope",
        "version": 2,
    },
    "payload": {
        "before": {
            "order_id": 17,
            "customer_name": "John Parker",
            "customer_email": "smithbreanna@example.org",
            "product_name": "Up-sized attitude-oriented toolset",
            "quantity": 23,
            "unit_price": 712.0,
            "total_amount": 16376.0,
            "payment_method": "CARD",
            "shipping_city": "Lake Annettemouth",
            "status": "PLACED",
            "order_date": 4226,
            "create_ts": "2026-12-11T07:23:50Z",
            "update_ts": "2026-12-11T07:23:50Z",
        },
        "after": {
            "order_id": 17,
            "customer_name": "John Parker",
            "customer_email": "smithbreanna@example.org",
            "product_name": "Up-sized attitude-oriented toolset",
            "quantity": 23,
            "unit_price": 712.0,
            "total_amount": 16376.0,
            "payment_method": "CARD",
            "shipping_city": "Lake Annettemouth",
            "status": "DELIVERED",
            "order_date": 4226,
            "create_ts": "2026-12-11T07:23:50Z",
            "update_ts": "2026-12-11T08:49:21Z",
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
            "query": null,
        },
        "transaction": null,
        "op": "u",
        "ts_ms": 1796978961573,
        "ts_us": 1796978961573196,
        "ts_ns": 1796978961573196146,
    },
}

'''

# sample value after CAST(value AS STRING) for DELETE. Note we have after as null. op= 'd'
'''
{
    "schema": {
        "type": "struct",
        "fields": [
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "before",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "after",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "version"},
                    {"type": "string", "optional": false, "field": "connector"},
                    {"type": "string", "optional": false, "field": "name"},
                    {"type": "int64", "optional": false, "field": "ts_ms"},
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.data.Enum",
                        "version": 1,
                        "parameters": {
                            "allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"
                        },
                        "default": "false",
                        "field": "snapshot",
                    },
                    {"type": "string", "optional": false, "field": "db"},
                    {"type": "string", "optional": true, "field": "sequence"},
                    {"type": "int64", "optional": true, "field": "ts_us"},
                    {"type": "int64", "optional": true, "field": "ts_ns"},
                    {"type": "string", "optional": true, "field": "table"},
                    {"type": "int64", "optional": false, "field": "server_id"},
                    {"type": "string", "optional": true, "field": "gtid"},
                    {"type": "string", "optional": false, "field": "file"},
                    {"type": "int64", "optional": false, "field": "pos"},
                    {"type": "int32", "optional": false, "field": "row"},
                    {"type": "int64", "optional": true, "field": "thread"},
                    {"type": "string", "optional": true, "field": "query"},
                ],
                "optional": false,
                "name": "io.debezium.connector.mysql.Source",
                "version": 1,
                "field": "source",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "id"},
                    {"type": "int64", "optional": false, "field": "total_order"},
                    {
                        "type": "int64",
                        "optional": false,
                        "field": "data_collection_order",
                    },
                ],
                "optional": true,
                "name": "event.block",
                "version": 1,
                "field": "transaction",
            },
            {"type": "string", "optional": false, "field": "op"},
            {"type": "int64", "optional": true, "field": "ts_ms"},
            {"type": "int64", "optional": true, "field": "ts_us"},
            {"type": "int64", "optional": true, "field": "ts_ns"},
        ],
        "optional": false,
        "name": "cdc.ecommerce.orders.Envelope",
        "version": 2,
    },
    "payload": {
        "before": {
            "order_id": 40,
            "customer_name": "Vicki Abbott",
            "customer_email": "johnchambers@example.com",
            "product_name": "Right-sized real-time contingency",
            "quantity": 48,
            "unit_price": 52.0,
            "total_amount": 2496.0,
            "payment_method": "CASH",
            "shipping_city": "North Jennifer",
            "status": "PLACED",
            "order_date": 18000,
            "create_ts": "2026-12-11T07:25:12Z",
            "update_ts": "2026-12-11T07:25:12Z",
        },
        "after": null,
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
            "pos": 1046,
            "row": 0,
            "thread": 150,
            "query": null,
        },
        "transaction": null,
        "op": "d",
        "ts_ms": 1796978961511,
        "ts_us": 1796978961511406,
        "ts_ns": 1796978961511406281,
    },
}

'''

# sample value after CAST(value AS STRING) for CREATE. Note we have before as null. op= 'c' - 
'''
{
    "schema": {
        "type": "struct",
        "fields": [
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "before",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "after",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "version"},
                    {"type": "string", "optional": false, "field": "connector"},
                    {"type": "string", "optional": false, "field": "name"},
                    {"type": "int64", "optional": false, "field": "ts_ms"},
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.data.Enum",
                        "version": 1,
                        "parameters": {
                            "allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"
                        },
                        "default": "false",
                        "field": "snapshot",
                    },
                    {"type": "string", "optional": false, "field": "db"},
                    {"type": "string", "optional": true, "field": "sequence"},
                    {"type": "int64", "optional": true, "field": "ts_us"},
                    {"type": "int64", "optional": true, "field": "ts_ns"},
                    {"type": "string", "optional": true, "field": "table"},
                    {"type": "int64", "optional": false, "field": "server_id"},
                    {"type": "string", "optional": true, "field": "gtid"},
                    {"type": "string", "optional": false, "field": "file"},
                    {"type": "int64", "optional": false, "field": "pos"},
                    {"type": "int32", "optional": false, "field": "row"},
                    {"type": "int64", "optional": true, "field": "thread"},
                    {"type": "string", "optional": true, "field": "query"},
                ],
                "optional": false,
                "name": "io.debezium.connector.mysql.Source",
                "version": 1,
                "field": "source",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "id"},
                    {"type": "int64", "optional": false, "field": "total_order"},
                    {
                        "type": "int64",
                        "optional": false,
                        "field": "data_collection_order",
                    },
                ],
                "optional": true,
                "name": "event.block",
                "version": 1,
                "field": "transaction",
            },
            {"type": "string", "optional": false, "field": "op"},
            {"type": "int64", "optional": true, "field": "ts_ms"},
            {"type": "int64", "optional": true, "field": "ts_us"},
            {"type": "int64", "optional": true, "field": "ts_ns"},
        ],
        "optional": false,
        "name": "cdc.ecommerce.orders.Envelope",
        "version": 2,
    },
    "payload": {
        "before": null,
        "after": {
            "order_id": 46,
            "customer_name": "Tamara Shepherd",
            "customer_email": "barkerkaren@example.com",
            "product_name": "Assimilated content-based strategy",
            "quantity": 31,
            "unit_price": 887.0,
            "total_amount": 27497.0,
            "payment_method": "CARD",
            "shipping_city": "West Tina",
            "status": "PLACED",
            "order_date": 16449,
            "create_ts": "2026-12-11T08:49:21Z",
            "update_ts": "2026-12-11T08:49:21Z",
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
            "pos": 1503,
            "row": 0,
            "thread": 150,
            "query": null,
        },
        "transaction": null,
        "op": "c",
        "ts_ms": 1796978961512,
        "ts_us": 1796978961512659,
        "ts_ns": 1796978961512659770,
    },
}

'''

# Sample value with r, means initial read snapshot, that is before the cdc connectr started what events we had in DB
'''
{
    "schema": {
        "type": "struct",
        "fields": [
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "before",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "int32", "optional": false, "field": "order_id"},
                    {"type": "string", "optional": true, "field": "customer_name"},
                    {"type": "string", "optional": true, "field": "customer_email"},
                    {"type": "string", "optional": true, "field": "product_name"},
                    {"type": "int32", "optional": true, "field": "quantity"},
                    {"type": "double", "optional": true, "field": "unit_price"},
                    {"type": "double", "optional": true, "field": "total_amount"},
                    {"type": "string", "optional": true, "field": "payment_method"},
                    {"type": "string", "optional": true, "field": "shipping_city"},
                    {"type": "string", "optional": true, "field": "status"},
                    {
                        "type": "int32",
                        "optional": true,
                        "name": "io.debezium.time.Date",
                        "version": 1,
                        "field": "order_date",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "create_ts",
                    },
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.time.ZonedTimestamp",
                        "version": 1,
                        "field": "update_ts",
                    },
                ],
                "optional": true,
                "name": "cdc.ecommerce.orders.Value",
                "field": "after",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "version"},
                    {"type": "string", "optional": false, "field": "connector"},
                    {"type": "string", "optional": false, "field": "name"},
                    {"type": "int64", "optional": false, "field": "ts_ms"},
                    {
                        "type": "string",
                        "optional": true,
                        "name": "io.debezium.data.Enum",
                        "version": 1,
                        "parameters": {
                            "allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"
                        },
                        "default": "false",
                        "field": "snapshot",
                    },
                    {"type": "string", "optional": false, "field": "db"},
                    {"type": "string", "optional": true, "field": "sequence"},
                    {"type": "int64", "optional": true, "field": "ts_us"},
                    {"type": "int64", "optional": true, "field": "ts_ns"},
                    {"type": "string", "optional": true, "field": "table"},
                    {"type": "int64", "optional": false, "field": "server_id"},
                    {"type": "string", "optional": true, "field": "gtid"},
                    {"type": "string", "optional": false, "field": "file"},
                    {"type": "int64", "optional": false, "field": "pos"},
                    {"type": "int32", "optional": false, "field": "row"},
                    {"type": "int64", "optional": true, "field": "thread"},
                    {"type": "string", "optional": true, "field": "query"},
                ],
                "optional": false,
                "name": "io.debezium.connector.mysql.Source",
                "version": 1,
                "field": "source",
            },
            {
                "type": "struct",
                "fields": [
                    {"type": "string", "optional": false, "field": "id"},
                    {"type": "int64", "optional": false, "field": "total_order"},
                    {
                        "type": "int64",
                        "optional": false,
                        "field": "data_collection_order",
                    },
                ],
                "optional": true,
                "name": "event.block",
                "version": 1,
                "field": "transaction",
            },
            {"type": "string", "optional": false, "field": "op"},
            {"type": "int64", "optional": true, "field": "ts_ms"},
            {"type": "int64", "optional": true, "field": "ts_us"},
            {"type": "int64", "optional": true, "field": "ts_ns"},
        ],
        "optional": false,
        "name": "cdc.ecommerce.orders.Envelope",
        "version": 2,
    },
    "payload": {
        "before": null,
        "after": {
            "order_id": 374,
            "customer_name": "Tonya Rodgers",
            "customer_email": "swilliams@example.org",
            "product_name": "Assimilated 24hour system engine",
            "quantity": 83,
            "unit_price": 764.0,
            "total_amount": 63412.0,
            "payment_method": "UPI",
            "shipping_city": "Ellisstad",
            "status": "PLACED",
            "order_date": 12774,
            "create_ts": "2026-12-13T17:26:24Z",
            "update_ts": "2026-12-13T17:28:20Z",
        },
        "source": {
            "version": "3.2.6-4",
            "connector": "mysql",
            "name": "cdc",
            "ts_ms": 1797182997000,
            "snapshot": "true",
            "db": "ecommerce",
            "sequence": null,
            "ts_us": 1797182997000000,
            "ts_ns": 1797182997000000000,
            "table": "orders",
            "server_id": 0,
            "gtid": null,
            "file": "mysql-bin-changelog.000016",
            "pos": 158,
            "row": 0,
            "thread": null,
            "query": null,
        },
        "transaction": null,
        "op": "r",
        "ts_ms": 1797182997093,
        "ts_us": 1797182997093464,
        "ts_ns": 1797182997093464229,
    },
}



'''



# Glue database already created by cloudformation as part of infra.
# generated always as doc: https://docs.databricks.com/aws/en/tables/features/generated-columns
spark.sql(f"""
CREATE TABLE IF NOT EXISTS `spark_catalog`.`{args.databasename}`.`{args.tablename}` (
    `key` STRING,
    `value` STRING,
    `topic` STRING,
    `partition` INT,
    `offset` BIGINT,
    `timestamp` TIMESTAMP,
    `year` INT ,
    `month` INT ,
    `day` INT ,
    `hour` INT ,
    `minute` INT 
)
USING DELTA
PARTITIONED BY (`year`, `month`, `day`, `hour`, `minute`)
""") #location is inferred from the glue database URI.

df=df.selectExpr("CAST(value AS STRING) As value","CAST(key AS STRING) as key","topic","partition","offset","timestamp")

df=df.withColumn("year",F.year(F.to_date(F.col("timestamp"),"yyyy-MM-dd HH:mm:ss.SSS"))).\
withColumn("month",F.month(F.to_date(F.col("timestamp"),"yyyy-MM-dd HH:mm:ss.SSS"))).\
withColumn("day",F.day(F.to_date(F.col("timestamp"),"yyyy-MM-dd HH:mm:ss.SSS"))).\
withColumn("hour",F.hour(F.col("timestamp"))).\
withColumn("exact_minute",F.minute(F.col("timestamp"))).\
withColumn("minute",
           F.when((F.col("exact_minute")>=0) & (F.col("exact_minute")<15),F.lit(0)).\
            when((F.col("exact_minute")>=15) & (F.col("exact_minute")<30),F.lit(15)).\
            when((F.col("exact_minute")>=30) & (F.col("exact_minute")<45),F.lit(30)).\
            otherwise(F.lit(45))
)

df=df.drop("exact_minute")

# In some cases debezium emits nulls in values with a valid key.
#  These are tombstone events, for internal tracking and can be ignored. 
df=df.filter("value is not null")

# This uses default mode. It runs in micro-batch mode as fast as possible—equivalent to processingTime="0 seconds"

query = (
    df.writeStream.format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        f"{checkpoint_location}",
    )
    .toTable(f"spark_catalog.{args.databasename}.{args.tablename}")
)

query.awaitTermination()



'''

Sample query in athena to see results:

with cte as(
select *,
json_extract(value,'$.payload.after') as after,
json_extract(value,'$.payload.before') as before,
json_extract(value,'$.payload.op') as delta
FROM "AwsDataCatalog"."cdc_main"."ecommerce_orders_cdc_raw_main"
)
select after,before,delta from cte

'''