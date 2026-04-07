from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# -------------------------------
# 0. Spark Session with Iceberg
# -------------------------------
spark = SparkSession.builder \
    .appName("S3_to_Iceberg_MERGE_ETL") \
    .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.glue_catalog.warehouse", "s3://lakehouse-case-study-5/iceberg/") \
    .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog") \
    .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .getOrCreate()

# -------------------------------
# 1. Create Iceberg Table (if not exists)
# -------------------------------
spark.sql("""
CREATE TABLE IF NOT EXISTS glue_catalog.lakehouse_db_v2.orders (
    order_id INT,
    user_id INT,
    amount INT,
    status STRING,
    event_time BIGINT
)
USING iceberg
LOCATION 's3://lakehouse-case-study-5/iceberg/orders/'
""")

# -------------------------------
# 2. Read raw JSON from S3
# -------------------------------
df = spark.read.json("s3://lakehouse-case-study-5/raw/orders/")

# -------------------------------
# 3. Clean & Transform
# -------------------------------
df_clean = df.dropna() \
    .withColumn("order_id", col("order_id").cast("int")) \
    .withColumn("user_id", col("user_id").cast("int")) \
    .withColumn("amount", col("amount").cast("int")) \
    .withColumn("status", col("status").cast("string")) \
    .withColumn("event_time", col("event_time").cast("long"))

# -------------------------------
# 4. Keep ONLY latest record per order_id 🔥
# -------------------------------
window_spec = Window.partitionBy("order_id").orderBy(col("event_time").desc())

df_latest = df_clean \
    .withColumn("rn", row_number().over(window_spec)) \
    .filter(col("rn") == 1) \
    .drop("rn")

# -------------------------------
# 5. Create temp view for MERGE
# -------------------------------
df_latest.createOrReplaceTempView("updates")

# -------------------------------
# 6. MERGE INTO Iceberg Table 🔥
# -------------------------------
spark.sql("""
MERGE INTO glue_catalog.lakehouse_db_v2.orders t
USING updates s
ON t.order_id = s.order_id

WHEN MATCHED AND s.event_time > t.event_time THEN UPDATE SET
  t.user_id = s.user_id,
  t.amount = s.amount,
  t.status = s.status,
  t.event_time = s.event_time

WHEN NOT MATCHED THEN INSERT *
""")

# -------------------------------
# 7. Logging
# -------------------------------
print("MERGE completed successfully 🚀")
print("Total records processed:", df_latest.count())