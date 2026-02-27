import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

access_key = os.getenv("AWS_ACCESS_KEY_ID")
secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")

spark = SparkSession.builder \
    .appName("Weather Gold Aggregation") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.2,org.apache.hadoop:hadoop-aws:3.3.4") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.silver", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.silver.type", "hadoop") \
    .config("spark.sql.catalog.silver.warehouse", "s3a://weather-silver/warehouse") \
    .config("spark.sql.catalog.gold", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.gold.type", "hadoop") \
    .config("spark.sql.catalog.gold.warehouse", "s3a://weather-gold/warehouse") \
    .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint) \
    .config("spark.hadoop.fs.s3a.access.key", access_key) \
    .config("spark.hadoop.fs.s3a.secret.key", secret_key) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()



# 2. Read from Silver Hourly Table

# Spark doesn't care about files anymore; it just sees a table

hourly_df = spark.table("silver.weather.hourly")



# 3. Create Gold Aggregates (Daily Stats)

# We group by date to find the average and max temps

daily_summary_df = hourly_df.groupBy(
    F.to_date("hour_time").alias("report_date"),
    "timezone"
).agg(
    F.round(F.avg("temp_c"), 2).alias("avg_temp_c"),
    F.max("temp_c").alias("max_temp_c"),
    F.min("temp_c").alias("min_temp_c"),
    F.first("condition").alias("predominant_condition")
)



# 4. Write to Gold Iceberg Table

spark.sql("CREATE NAMESPACE IF NOT EXISTS gold.weather")

daily_summary_df.writeTo("gold.weather.daily_stats").createOrReplace()

print("GOLD LAYER SUCCESS: Daily stats summarized.")

daily_summary_df.show()
