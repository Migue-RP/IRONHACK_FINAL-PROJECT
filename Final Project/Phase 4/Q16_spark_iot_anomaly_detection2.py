from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, stddev, to_json, struct, coalesce, lit, to_timestamp, abs, expr
from pyspark.sql.types import StructType, DoubleType, StringType, TimestampType

def main():
    # 1. Initialize Spark Session with Kafka connector dependency
    spark = SparkSession.builder \
        .appName("Social Media") \
        .master("local[*]") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,"
            "net.snowflake:spark-snowflake_2.13:3.1.9,"
            "net.snowflake:snowflake-jdbc:3.28.0") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()


    spark.sparkContext.setLogLevel("WARN")

    schema = StructType() \
            .add("sensor_id", StringType()) \
            .add("temperature", DoubleType()) \
            .add("ts", StringType())

    # 2. Connect to the Kafka Topic
    kafka_stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "sensor_data") \
        .option("startingOffsets", "latest") \
        .load()
    
    # 3. Convert binary payload to usable text and break out JSON elements
    parsed_df = kafka_stream_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json("value", schema).alias("data")) \
        .select("data.*") \
        .withColumn("timestamp", to_timestamp(col("ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'")) \
        .drop("ts") \
        .withWatermark("timestamp", "1 hour")

    # 4. Calculate Rolling Statistics (1-hour window)
    df_stats = parsed_df \
        .groupBy(
            window(col("timestamp"), "1 hour", "5 minutes"), #creates 1 hour window with window.end and window.start
            col("sensor_id")
        ) \
        .agg(
            avg("temperature").alias("rolling_mean"),
            stddev("temperature").alias("rolling_stddev")
        ) \
        .select("window.start", "window.end", "sensor_id", "rolling_mean", "rolling_stddev")
    # 6. Join window agg with real-time data
    df_joined = parsed_df.join(df_stats, "sensor_id")
    #7. Filter anomalies (temperature > 3 standard deviations from the 1-hour rolling mean per sensor)
    df_alerts = df_joined.filter(
        (col("rolling_stddev").isNotNull()) &
        (col("temperature") > (col("rolling_mean") + (3 * col("rolling_stddev"))))
    )
    #8. Prepare kafka format
    anomalies_df = df_alerts.select(
        col("sensor_id").alias("key"),
        to_json(struct("*")).alias("value")
    )
        
    
    # 6. Stream Execution to Snowflake and kafka via foreachBatch
    # This keeps the stream alive continuously monitoring Kafka
    query = anomalies_df.writeStream \
            .outputMode("append") \
            .foreachBatch(write_to_snowflake_kafka) \
            .option("checkpointLocation", "./snowflake_checkpoints_Q16/") \
            .start()
    
    print("Streaming pipeline initialized...")
    query.awaitTermination()
    
    
def write_to_snowflake_kafka(batch_df, batch_id):
    # Snowflake Configuration Options
    sfOptions = {
        "sfURL": "VYTWKTY-TC76598.snowflakecomputing.com",
        "sfUser": "MIGUERP89",
        "sfPassword": "xxxxxxx",
        "authenticator": "snowflake", 
        "sfDatabase": "SENSOR_DB",
        "sfSchema": "PUBLIC",
        "sfWarehouse": "COMPUTE_WH",
        "sfRole": "ACCOUNTADMIN"
    }
    # Check if the micro-batch actually contains data before calling Snowflake
    row_count = batch_df.count()

    if row_count == 0:
        return
    
    print(f"Processing micro-batch ID: {batch_id} | Rows: {row_count}")
    
    batch_df.show(truncate=False)
    # Write to Kafka
    batch_df.select(to_json(struct("*")).alias("value")) \
        .write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("topic", "sensor_alerts") \
        .save()

    # Write to Snowflake
    batch_df.write \
            .format("snowflake") \
            .options(**sfOptions) \
            .option("dbtable", "SENSOR_ALERTS") \
            .mode("append") \
            .save()


if __name__ == "__main__":
    main()





df_stats = df_clean \
    .groupBy(
        window(col("timestamp"), "1 hour", "5 minutes"), #creates 1 hour window with window.end and window.start
        col("sensor_id")
    ) \
    .agg(
        avg("temperature").alias("rolling_mean"),
        stddev("temperature").alias("rolling_stddev")
    ) \
    .select("window.start", "window.end", "sensor_id", "rolling_mean", "rolling_stddev")
# 6. Join window agg with real-time data
df_joined = df_clean.join(df_stats, "sensor_id")
#7. Filter anomalies (temperature > 3 standard deviations from the 1-hour rolling mean per sensor)
df_alerts = df_joined.filter(
    (col("rolling_stddev").isNotNull()) &
    (col("temperature") > (col("rolling_mean") + (3 * col("rolling_stddev"))))
)
#8. Prepare kafka format
df_kafka_alerts = df_alerts.select(
    col("sensor_id").alias("key"),
    to_json(struct("*")).alias("value")
)