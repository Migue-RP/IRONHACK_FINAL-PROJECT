
from pyspark.sql import SparkSession
from pyspark.sql.functions import when, size, col, from_json, current_timestamp, concat_ws, to_date, date_format
from pyspark.sql.types import StructType, StructField, StringType, ArrayType

def write_to_snowflake(batch_df, batch_id):
    # Snowflake Configuration Options
    sfOptions = {
        "sfURL": "VYTWKTY-TC76598.snowflakecomputing.com",
        "sfUser": "MIGUERP89",
        "sfPassword": "xxxxxxxxx",
        "authenticator": "snowflake", 
        "sfDatabase": "SOCIAL_MEDIA_DB",
        "sfSchema": "RAW",
        "sfWarehouse": "COMPUTE_WH",
        "sfRole": "ACCOUNTADMIN"
    }
    
    # Check if the micro-batch actually contains data before calling Snowflake
    row_count = batch_df.count()

    if row_count == 0:
        return

    print(f"Processing micro-batch ID: {batch_id} | Rows: {row_count}")
    batch_df.write \
            .format("snowflake") \
            .options(**sfOptions) \
            .option("dbtable", "RAW_EVENTS") \
            .mode("append") \
            .save()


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
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    print("Spark version:", spark.version)

    spark.sparkContext.setLogLevel("WARN")

    # 2. Define Schema
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("actor_user_id", StringType(), True),
        StructField("target_user_id", StringType(), True),
        StructField("target_post_id", StringType(), True),
        StructField("target_author_id", StringType(), True),
        StructField("comment_text", StringType(), True),
        StructField("hashtags", ArrayType(StringType()), True),
        StructField("timestamp", StringType(), True)
    ])

    # 3. Connect to the Kafka Topic
    kafka_stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "social_media_events") \
        .option("startingOffsets", "latest") \
        .load()
    
    # 4. Convert binary payload to usable text and break out JSON elements
    parsed_df = kafka_stream_df \
        .selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("parsed_at", current_timestamp())
    
    # 5. Cast Data Type. Filter out malformed records. Clean hashtags. 
    events_df = parsed_df.withColumn("timestamp", col("timestamp").cast("timestamp"))
    filtered_events_df = events_df.filter(
        col("event_id").isNotNull() & 
        col("event_type").isNotNull() & 
        col("actor_user_id").isNotNull())
    
    clean_events_df =  filtered_events_df.withColumn("hashtags",
    when(size(col("hashtags")) == 0,None).otherwise(concat_ws(" ", col("hashtags"))))

    transformed_df = clean_events_df \
        .withColumn("event_date", to_date(col("timestamp"))) \
        .withColumn("event_time", date_format(col("timestamp"), "HH:mm:ss")) \
    

    # 6. Stream Execution to Snowflake via foreachBatch
    # This keeps the stream alive continuously monitoring Kafka
    query = transformed_df.writeStream \
        .foreachBatch(write_to_snowflake) \
        .option("checkpointLocation", "./snowflake_checkpoints/") \
        .start()

    print("Real-time streaming pipeline initialized. Active and loading into Snowflake RAW layer...")
    query.awaitTermination()

if __name__ == "__main__":
    main()