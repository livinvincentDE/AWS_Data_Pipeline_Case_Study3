from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# -------------------------------
# 0. Spark Session (Hudi Ready)
# -------------------------------
spark = SparkSession.builder \
    .appName("Hudi_ETL_CDC_Pipeline") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .getOrCreate()

# -------------------------------
# 1. Define Paths
# -------------------------------
input_path = "s3://lakehouse-case-study-5/raw/orders/"
hudi_path = "s3://lakehouse-case-study-5/hudi/orders/"
cdc_output_path = "s3://lakehouse-case-study-5/cdc-output/"

# -------------------------------
# 2. Read Raw JSON
# -------------------------------
df = spark.read.json(input_path)

# -------------------------------
# 3. Clean & Transform
# -------------------------------
df_clean = df.dropna() \
    .withColumn("order_id", col("order_id").cast("string")) \
    .withColumn("user_id", col("user_id").cast("int")) \
    .withColumn("amount", col("amount").cast("int")) \
    .withColumn("status", col("status").cast("string")) \
    .withColumn("event_time", col("event_time").cast("long"))

# -------------------------------
# 4. Hudi Upsert Config 🔥
# -------------------------------
hudi_options = {
    'hoodie.table.name': 'orders_hudi',
    'hoodie.datasource.write.recordkey.field': 'order_id',
    'hoodie.datasource.write.precombine.field': 'event_time',
    'hoodie.datasource.write.operation': 'upsert',
    'hoodie.datasource.write.table.type': 'COPY_ON_WRITE'
}

# -------------------------------
# 5. Write to Hudi (UPSERT)
# -------------------------------
df_clean.write.format("hudi") \
    .options(**hudi_options) \
    .mode("append") \
    .save(hudi_path)

print("Hudi upsert completed 🚀")

# -------------------------------
# 6. Get Commit Times (for CDC)
# -------------------------------
commit_df = spark.read.format("hudi") \
    .load(hudi_path) \
    .select("_hoodie_commit_time") \
    .distinct()

commit_df.show()

# -------------------------------
# 7. CDC Incremental Read 🔥
# -------------------------------
# Replace with actual earlier commit time from output above
begin_time = "20260407120000"

df_incremental = spark.read.format("hudi") \
    .option("hoodie.datasource.query.type", "incremental") \
    .option("hoodie.datasource.read.begin.instanttime", begin_time) \
    .load(hudi_path)

print("Incremental CDC data:")
df_incremental.show()

# -------------------------------
# 8. Write CDC Output
# -------------------------------
df_incremental.write.mode("append") \
    .parquet(cdc_output_path)

print("CDC pipeline completed 💯")