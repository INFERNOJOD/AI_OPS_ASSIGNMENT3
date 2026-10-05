import os
import time
import glob

import ray
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pyarrow.csv as pacsv


DATA_DIR = "/data/yellow_taxi"
LOOKUP = "/data/taxi_zone_lookup.csv"
OUT_DIR = os.environ.get("OUT_DIR", "/output/ray_cleaned")
LIMIT = int(os.environ.get("LIMIT_FILES", "0"))
ONLY = os.environ.get("ONLY", "")
USE_UDF = os.environ.get("USE_UDF", "1") == "1"


SCHEMA = pa.schema([
    ("tpep_pickup_datetime", pa.timestamp("us")),
    ("tpep_dropoff_datetime", pa.timestamp("us")),
    ("passenger_count", pa.int32()),
    ("trip_distance", pa.float64()),
    ("PULocationID", pa.int32()),
    ("DOLocationID", pa.int32()),
    ("fare_amount", pa.float64()),
    ("total_amount", pa.float64()),
])

COLS = SCHEMA.names

KEY_COLS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
]


# 1 + 2. Ingest + cleanse + exact per-file dedupe.
#
# Each input item represents exactly one monthly file.
# The function reads that complete file inside one Ray task,
# so the full file is the deduplication unit.
def load_clean_dedupe(batch: pa.Table) -> pa.Table:
    path = batch["path"][0].as_py()

    t = (
        pq.read_table(path, columns=COLS)
        .select(COLS)
        .cast(SCHEMA, safe=False)
    )

    mask = None

    for c in KEY_COLS:
        m = pc.is_valid(t[c])
        mask = m if mask is None else pc.and_(mask, m)

    t = t.filter(mask)

    # Exact full-row deduplication.
    return t.group_by(COLS, use_threads=False).aggregate([])


# 3a. Join with taxi-zone lookup twice.
#
# The lookup has only 265 rows, so keep it local to the task
# rather than performing a distributed shuffle join.
def enrich(t: pa.Table) -> pa.Table:
    z = pacsv.read_csv(LOOKUP).select(
        ["LocationID", "Borough", "Zone", "service_zone"]
    )

    z = z.set_column(
        0,
        "LocationID",
        pc.cast(z["LocationID"], pa.int32()),
    )

    pickup_zones = z.rename_columns([
        "PULocationID",
        "pickup_borough",
        "pickup_zone",
        "pickup_service_zone",
    ])

    dropoff_zones = z.rename_columns([
        "DOLocationID",
        "dropoff_borough",
        "dropoff_zone",
        "dropoff_service_zone",
    ])

    t = t.join(
        pickup_zones,
        keys="PULocationID",
        right_keys="PULocationID",
        join_type="left outer",
    )

    t = t.join(
        dropoff_zones,
        keys="DOLocationID",
        right_keys="DOLocationID",
        join_type="left outer",
    )

    return t


# 3b. Same custom Python UDF logic as Spark.
def avg_speed_mph(distance, pickup, dropoff):
    if distance is None or pickup is None or dropoff is None:
        return None

    hours = (dropoff - pickup).total_seconds() / 3600.0

    if hours <= 0:
        return None

    return round(distance / hours, 4)


def add_speed(t: pa.Table) -> pa.Table:
    out = []

    for i in range(0, t.num_rows, 200_000):
        s = t.slice(i, 200_000)

        d = s["trip_distance"].to_pylist()
        p = s["tpep_pickup_datetime"].to_pylist()
        o = s["tpep_dropoff_datetime"].to_pylist()

        out.append(
            pa.array(
                [
                    avg_speed_mph(a, b, c)
                    for a, b, c in zip(d, p, o)
                ],
                type=pa.float64(),
            )
        )

    return t.append_column(
        "avg_speed_mph",
        pa.chunked_array(out),
    )

ray.init(address="auto")

files = sorted(glob.glob(f"{DATA_DIR}/*.parquet"))

if ONLY:
    files = [f for f in files if ONLY in f]

if LIMIT:
    files = files[:LIMIT]

print("files:", len(files), "| UDF:", USE_UDF)

t0 = time.time()

# One Ray input item per monthly file.
# override_num_blocks=len(files) keeps the file-level input structure.
ds = ray.data.from_items(
    [{"path": f} for f in files],
    override_num_blocks=len(files),
)

ds = ds.map_batches(
    load_clean_dedupe,
    batch_format="pyarrow",
    batch_size=1,
    num_cpus=2,
)

ds = ds.map_batches(
    enrich,
    batch_format="pyarrow",
    batch_size=None,
)

if USE_UDF:
    ds = ds.map_batches(
        add_speed,
        batch_format="pyarrow",
        batch_size=None,
    )

ds.write_parquet(OUT_DIR)

elapsed = time.time() - t0

print("TOTAL elapsed (ingest -> export):", round(elapsed, 1), "s")

ray.shutdown()
