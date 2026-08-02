"""Kafka to Iceberg Bronze/Silver/Gold streaming pipeline."""
from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("fraud-lakehouse").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.fraud")
spark.sql("""CREATE TABLE IF NOT EXISTS lakehouse.fraud.bronze_payments (
  kafka_timestamp timestamp, partition int, offset bigint, raw_json string
) USING iceberg PARTITIONED BY (days(kafka_timestamp))""")
spark.sql("""CREATE TABLE IF NOT EXISTS lakehouse.fraud.silver_payments (
  event_id string, event_time timestamp, account_id string, card_id string,
  amount decimal(14,2), currency string, merchant_id string, country string,
  ip_address string, is_suspicious boolean
) USING iceberg PARTITIONED BY (days(event_time))""")
schema = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("event_time", T.TimestampType()),
    T.StructField("account_id", T.StringType()), T.StructField("card_id", T.StringType()),
    T.StructField("amount", T.DecimalType(14, 2)), T.StructField("currency", T.StringType()),
    T.StructField("merchant_id", T.StringType()), T.StructField("country", T.StringType()),
    T.StructField("ip_address", T.StringType()), T.StructField("is_suspicious", T.BooleanType()),
])
raw = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "redpanda:9092") \
    .option("subscribe", "payments-enriched").option("startingOffsets", "earliest").load()
bronze = raw.select(F.col("timestamp").alias("kafka_timestamp"), "partition", "offset",
                    F.col("value").cast("string").alias("raw_json"))
silver = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("v")).select("v.*") \
    .withWatermark("event_time", "2 minutes").dropDuplicates(["event_id"])
bronze.writeStream.format("iceberg").outputMode("append") \
    .option("path", "lakehouse.fraud.bronze_payments") \
    .option("checkpointLocation", "s3a://warehouse/checkpoints/bronze").start()
silver.writeStream.format("iceberg").outputMode("append") \
    .option("path", "lakehouse.fraud.silver_payments") \
    .option("checkpointLocation", "s3a://warehouse/checkpoints/silver").start()


def update_gold(batch, _):
    spark.sql("""CREATE TABLE IF NOT EXISTS lakehouse.fraud.gold_hourly (
      window_start timestamp, country string, transactions bigint,
      suspicious bigint, volume decimal(20,2)
    ) USING iceberg PARTITIONED BY (days(window_start))""")
    batch.groupBy(F.window("event_time", "1 hour"), "country").agg(
        F.count("*").alias("transactions"),
        F.sum(F.col("is_suspicious").cast("long")).alias("suspicious"),
        F.sum("amount").alias("volume"),
    ).select(F.col("window.start").alias("window_start"), "country", "transactions",
             "suspicious", "volume").writeTo("lakehouse.fraud.gold_hourly").append()


silver.writeStream.foreachBatch(update_gold) \
    .option("checkpointLocation", "s3a://warehouse/checkpoints/gold").start()
spark.streams.awaitAnyTermination()
