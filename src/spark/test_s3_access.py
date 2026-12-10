import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = "s3a://user-m-lebourdais-ece/bigdata_project"

start = time.time()
spark = SparkSession.builder.appName("test_s3_access").master("local[*]").getOrCreate()
print(f"Spark start: {time.time() - start:.2f} s")

start = time.time()
df = spark.read.csv(f"{BUCKET}/test/sample.csv", header=True, inferSchema=True)
df_clean = (
    df.dropDuplicates(["city", "temperature"])
    .filter(F.col("temperature").isNotNull())
)
df_clean.write.mode("overwrite").parquet(f"{BUCKET}/test/sample_clean")
print(f"Read + transform + write: {time.time() - start:.2f} s")

df_clean.show()
spark.stop()