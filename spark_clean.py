import os
import time
import glob
from functools import reduce

from pyspark.sql.types import DoubleType
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


DATA_DIR = "/data/yellow_taxi"
ZONE_FILE = "/data/taxi_zone_lookup.csv"
OUTPUT_PATH = "/output/spark_cleaned"

USE_UDF = os.environ.get("USE_UDF", "1") == "1"

COLS = {
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "int",
    "trip_distance": "double",
    "PULocationID": "int",
    "DOLocationID": "int",
    "fare_amount": "double",
    "total_amount": "double",
}


spark = (
    SparkSession.builder
    .appName("spark_clean")
    .master("spark://spark-master:7077")
    .config("spark.executor.cores", "2")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

t_start = time.time()

# 1. Ingest all monthly Parquet files
files = sorted(glob.glob(f"{DATA_DIR}/*.parquet"))
print("Input files:", len(files))
print("USE_UDF:", USE_UDF)

dfs = []
for f in files:
    df = spark.read.parquet(f).select(
        *[F.col(c).cast(t).alias(c) for c, t in COLS.items()]
    )
    dfs.append(df)

raw = reduce(
    lambda a, b: a.unionByName(b, allowMissingColumns=True),
    dfs
)

# 2. Cleanse nulls and duplicates
key_cols = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
]

clean = (
    raw
    .dropna(subset=key_cols)
    .dropDuplicates()
)

# 3. Heavy join with taxi zone lookup
zones = (
    spark.read
    .option("header", True)
    .csv(ZONE_FILE)
    .select(
        F.col("LocationID").cast("int").alias("LocationID"),
        "Borough",
        "Zone",
        "service_zone",
    )
)

pickup_zones = zones.select(
    F.col("LocationID").alias("pickup_location_id"),
    F.col("Borough").alias("pickup_borough"),
    F.col("Zone").alias("pickup_zone"),
    F.col("service_zone").alias("pickup_service_zone"),
)

dropoff_zones = zones.select(
    F.col("LocationID").alias("dropoff_location_id"),
    F.col("Borough").alias("dropoff_borough"),
    F.col("Zone").alias("dropoff_zone"),
    F.col("service_zone").alias("dropoff_service_zone"),
)

joined = (
    clean
    .join(
        pickup_zones,
        clean.PULocationID == pickup_zones.pickup_location_id,
        "left",
    )
    .drop("pickup_location_id")
    .join(
        dropoff_zones,
        clean.DOLocationID == dropoff_zones.dropoff_location_id,
        "left",
    )
    .drop("dropoff_location_id")
)


# 4. Python UDF for average speed
def avg_speed_mph(distance, pickup, dropoff):
    if distance is None or pickup is None or dropoff is None:
        return None

    hours = (dropoff - pickup).total_seconds() / 3600.0

    if hours <= 0:
        return None

    return round(distance / hours, 4)


if USE_UDF:
    speed_udf = F.udf(avg_speed_mph, DoubleType())

    result = joined.withColumn(
        "avg_speed_mph",
        speed_udf(
            "trip_distance",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
        ),
    )
else:
    result = joined


# 5. Export to Parquet
result.write.mode("overwrite").parquet(OUTPUT_PATH)

elapsed = time.time() - t_start

print("Export completed:", OUTPUT_PATH)
print("Total elapsed:", round(elapsed, 1), "s")

spark.stop()
