import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

access_key = os.getenv("AWS_ACCESS_KEY_ID")
secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")

# 1. Enhanced Session with Iceberg Catalog
# We add the Iceberg runtime and define a catalog named 'silver_catalog'
spark = SparkSession.builder \
    .appName("Weather Cleaning Iceberg") \
    .master("local[*]") \
    .config("spark.jars.packages", 
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.2,"
            "org.apache.hadoop:hadoop-aws:3.3.4") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.silver_catalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.silver_catalog.type", "hadoop") \
    .config("spark.sql.catalog.silver_catalog.warehouse", "s3a://weather-silver/warehouse") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", access_key) \
    .config("spark.hadoop.fs.s3a.secret.key", secret_key) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

# 2. Read from Bronze
df = spark.read \
    .option("recursiveFileLookup", "true") \
    .json("s3a://weather-bronze/Valencia/")

print(f"DEBUG: Rows read from Bronze: {df.count()}")

if df.count() == 0:
    print("ERROR: No data found. Exiting.")
    exit()

# --- Your existing transformation logic (identical to before) ---
current_df = df.select(
    F.col("timezone"),
    F.col("current.dt").alias("timestamp_utc"),
    (F.col("current.temp") - 273.15).alias("temp_c"),
    (F.col("current.feels_like") - 273.15).alias("feels_like_c"),
    F.col("current.humidity").alias("humidity_pct"),
    F.col("current.uvi").alias("uv_index"),
    F.col("current.wind_speed").alias("wind_speed_ms"),
    F.col("current.weather")[0].getField("description").alias("condition"),
    F.from_unixtime(F.col("current.sunrise")).alias("sunrise_time"),
    F.from_unixtime(F.col("current.sunset")).alias("sunset_time")
)

minutely_df = df.select(F.col("timezone"), F.explode("minutely").alias("m")).select(
    "timezone", F.from_unixtime(F.col("m.dt")).cast("timestamp").alias("forecast_time"),
    F.col("m.precipitation").alias("precipitation_mm")
)

hourly_df = df.select(F.col("timezone"), F.explode("hourly").alias("h")).select(
    F.col("timezone"), F.from_unixtime(F.col("h.dt")).cast("timestamp").alias("hour_time"),
    (F.col("h.temp") - 273.15).alias("temp_c"),
    F.col("h.weather")[0].getField("description").alias("condition")
)

daily_df = df.select(F.col("timezone"), F.explode("daily").alias("d")).select(
    F.col("timezone"), F.from_unixtime(F.col("d.dt")).cast("date").alias("forecast_date"),
    (F.col("d.temp.min") - 273.15).alias("min_temp_c"),
    (F.col("d.temp.max") - 273.15).alias("max_temp_c")
)

load_time = F.current_timestamp()
current_df = current_df.withColumn("ingested_at", load_time)
minutely_df = minutely_df.withColumn("ingested_at", load_time)
hourly_df = hourly_df.withColumn("ingested_at", load_time)
daily_df = daily_df.withColumn("ingested_at", load_time)

# 3. Write to Iceberg Tables
# Instead of writing to a path, we create/append to tables in our catalog
spark.sql("CREATE NAMESPACE IF NOT EXISTS silver_catalog.weather")

# writeTo is the standard way to write Iceberg tables
# .createOrReplace() is good for the first time, or use .append()
current_df.writeTo("silver_catalog.weather.current").createOrReplace()
minutely_df.writeTo("silver_catalog.weather.minutely").createOrReplace()
hourly_df.writeTo("silver_catalog.weather.hourly").createOrReplace()
daily_df.writeTo("silver_catalog.weather.daily").createOrReplace()

print("SUCCESS: Data written to Iceberg tables.")

