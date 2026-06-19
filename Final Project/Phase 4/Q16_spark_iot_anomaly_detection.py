from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, stddev, to_json, struct, coalesce, lit
from pyspark.sql.types import StructType, DoubleType, StringType, TimestampType

def main():
    # 1. Initialize Spark Session with Kafka connector dependency
    spark = SparkSession.builder \
        .appName("Social Media") \
        .master("local[2]") \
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
            .add("ts", TimestampType())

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
        .withWatermark("ts", "10 minutes")
    
   # 4. Calculate Rolling Statistics (1-hour window)
    stats_df = parsed_df.groupBy(
            window("ts", "1 hour"), "sensor_id").agg(
            avg("temperature").alias("avg_temp"),
            coalesce(stddev("temperature"), lit(0.0)).alias("stddev_temp")
        )

    # 5. Detect Anomalies
    anomalies_df = parsed_df.alias("e").join(
            stats_df.alias("s"),
            (col("e.sensor_id") == col("s.sensor_id")) &
            (col("e.ts") >= col("s.window.start")) &
            (col("e.ts") < col("s.window.end"))
        ).filter(
            (col("temperature") > (col("avg_temp") + (3 * col("stddev_temp")))) |
            (col("temperature") < (col("avg_temp") - (3 * col("stddev_temp"))))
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
        "sfPassword": "xxxxxxxx",
        "authenticator": "snowflake", 
        "sfDatabase": "SENSOR_DB",
        "sfSchema": "PUBLIC",
        "sfWarehouse": "COMPUTE_WH",
        "sfRole": "ACCOUNTADMIN"
    }
    batch_df.persist()
    # Check if the micro-batch actually contains data before calling Snowflake
    row_count = batch_df.count()

    if row_count == 0:
        return
    print(f"Processing micro-batch ID: {batch_id} | Rows: {row_count}")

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

    batch_df.unpersist()

if __name__ == "__main__":
    main()
