import time
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BASE = "s3a://user-m-lebourdais-ece/bigdata_project"
BRONZE = f"{BASE}/bronze/velib/velib_*.json"
SILVER = f"{BASE}/silver/velib"

start_total = time.time()

start = time.time()
spark = (
    SparkSession.builder.appName("silver_velib_spark")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
time_start = time.time() - start

start = time.time()
raw = (
    spark.read.option("multiLine", True).json(BRONZE)
    .withColumn("file_name", F.input_file_name())
    .withColumn("r", F.explode("results"))
)
raw = raw.cache()
n_raw = raw.count()
time_read = time.time() - start

start = time.time()
typed = raw.select(
    F.to_timestamp(
        F.regexp_extract("file_name", r"velib_(\d{8}T\d{6}Z)", 1),
        "yyyyMMdd'T'HHmmss'Z'",
    ).alias("releve_a"),
    F.col("r.stationcode").cast("string").alias("code_station"),
    F.trim(F.col("r.name")).alias("nom"),
    F.col("r.capacity").cast("int").alias("capacite"),
    F.col("r.numbikesavailable").cast("int").alias("velos"),
    F.col("r.numdocksavailable").cast("int").alias("places"),
    (F.col("r.is_renting") == "OUI").alias("location_ouverte"),
    (F.col("r.is_returning") == "OUI").alias("retour_ouvert"),
    F.to_timestamp(F.col("r.duedate")).alias("maj_station"),
    F.col("r.nom_arrondissement_communes").alias("commune"),
)

first_reading = Window.partitionBy("code_station", "maj_station").orderBy("releve_a")
deduped = (
    typed.withColumn("rn", F.row_number().over(first_reading))
    .filter(F.col("rn") == 1)
    .drop("rn")
)
deduped = deduped.cache()
n_dedup = deduped.count()

valid = (
    (F.col("capacite") > 0)
    & (F.col("velos") >= 0)
    & (F.col("places") >= 0)
    & (F.col("velos") + F.col("places") <= F.col("capacite"))
)
silver = deduped.filter(valid)
quarantine = deduped.filter(~valid).withColumn(
    "motif",
    F.when(F.col("capacite").isNull() | (F.col("capacite") <= 0), "capacite_invalide")
    .when((F.col("velos") < 0) | (F.col("places") < 0), "valeur_negative")
    .otherwise("incoherence_velos_places_capacite"),
)
time_transform = time.time() - start

start = time.time()
silver.coalesce(1).write.mode("overwrite").parquet(f"{SILVER}/silver_velib_spark")
quarantine.coalesce(1).write.mode("overwrite").parquet(f"{SILVER}/quarantaine_velib_spark")
time_write = time.time() - start

n_silver = silver.count()
n_quarantine = quarantine.count()
time_total = time.time() - start_total

print("----- Row counts -----")
print(f"Raw rows (after explode): {n_raw}")
print(f"After deduplication:      {n_dedup}")
print(f"Silver:                   {n_silver}")
print(f"Quarantine:               {n_quarantine}")
quarantine.groupBy("motif").count().show(truncate=False)

print("----- Timings (seconds) -----")
print(f"Spark start: {time_start:.2f}")
print(f"Read:        {time_read:.2f}")
print(f"Transform:   {time_transform:.2f}")
print(f"Write:       {time_write:.2f}")
print(f"Total:       {time_total:.2f}")

spark.stop()