
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import sum, col, row_number, desc


def main():
    spark = (
        SparkSession.builder
        .appName("TopCustomers")
        .master("local[2]")
        .getOrCreate()
    )

    df_orders = spark.read.csv("Q11_orders.csv", header=True, inferSchema=True)
    df_customers = spark.read.csv("Q11_customers.csv", header=True, inferSchema=True)


    df_joined = df_orders.join(df_customers, on="customer_id", how="inner")
  
    df_spend_by_customer = df_joined.groupBy("city", "customer_id", "name").agg(sum("amount").alias("total_spend"))
    
    window_spec = Window.partitionBy("city").orderBy(desc("total_spend"))

    df_top5_per_city = (df_spend_by_customer.withColumn("rank", row_number().over(window_spec)).filter(col("rank") <= 5))

    df_top5_per_city.write.partitionBy("city").parquet("C:/Users/migue/Desktop/IRONHACK/week8/Final Project/Phase 4/Q11 output folder")

    spark.stop()

if __name__ == "__main__":
    main()
