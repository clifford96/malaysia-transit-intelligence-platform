from pyspark.sql.functions import col, from_json, current_timestamp, to_timestamp
from pyspark.sql.types import *


spark.sql("CREATE CATALOG IF NOT EXISTS main")
spark.sql("CREATE SCHEMA IF NOT EXISTS main.transit_bronze")


schema = StructType([
    StructField("entity_id", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("trip_id", StringType()),
    StructField("route_id", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("bearing", DoubleType()),
    StructField("speed", DoubleType()),
    StructField("event_timestamp", LongType()),
    StructField("ingestion_timestamp", LongType()),
    StructField("producer_timestamp_utc", StringType()),
    StructField("source", StringType()),
])


bootstrap_servers = dbutils.secrets.get("redpanda", "bootstrap_servers")
username = dbutils.secrets.get("redpanda", "username")
password = dbutils.secrets.get("redpanda", "password")


jaas_config = (
    "org.apache.kafka.common.security.scram.ScramLoginModule required "
    f'username="{username}" password="{password}";'
)


raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("subscribe", "vehicle_positions")
    .option("startingOffsets", "earliest")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
    .option("kafka.sasl.jaas.config", jaas_config)
    .load()
)


parsed_df = (
    raw_df
    .selectExpr(
        "CAST(key AS STRING) AS kafka_key",
        "CAST(value AS STRING) AS json_value",
        "topic",
        "partition",
        "offset",
        "timestamp AS kafka_timestamp"
    )
    .select(
        "kafka_key",
        "json_value",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        from_json(col("json_value"), schema).alias("data")
    )
    .select(
        "kafka_key",
        "json_value",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "data.*"
    )
    .withColumn("bronze_loaded_at", current_timestamp())
)


query = (
    parsed_df.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        "dbfs:/tmp/checkpoints/raw_vehicle_positions_v1"
    )
    .trigger(availableNow=True)
    .table("main.transit_bronze.raw_vehicle_positions")
)

query.awaitTermination()

print(query.status)
print(query.lastProgress)