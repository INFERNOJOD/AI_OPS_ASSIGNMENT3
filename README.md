# DA3408 A3: Spark vs. Ray, The Data Engineering Duel

This project compares Apache Spark and Ray on the same distributed data
preprocessing workload using the NYC Yellow Taxi dataset.

It compares the two frameworks on:

- End-to-end execution time
- CPU and memory utilization
- Python UDF overhead
- Distributed cluster execution (two workers each)

## For TAs: what to check

| Rubric item | Where to look |
|---|---|
| Cluster Orchestration (25) | `spark_master_final.png` (Spark Master, 2 alive workers), `spark_executors.png` (4040, 2 executors), `ray_dashboard_final.png` (Ray Dashboard, head + 2 workers), `ray_status_resources.png` (`ray status`, 4 CPU / 6 GiB), setup steps in `cluster/SETUP.md` |
| Pipeline Parity (25) | `spark_clean.py` and `ray_clean.py`, "Output Parity" section below, Section 3 of the report |
| Performance Analysis (20) | "Benchmark Results" and "Resource Usage" below, `resource_usage.png`, `spark_jobs.png`, `spark_stages.png`, `ray_jobs.png`, Sections 4 and 5 of the report |
| UDF Deep-Dive (15) | "Python UDF overhead" table below and Section 6 of the report |
| Documentation (15) | `AIOPS_REPORT_3.pdf` (5 pages, winner in Section 8), `AI_DISCLOSURE.md`, this README |

## Dataset

NYC TLC Yellow Taxi Parquet data for 2023-2025:

- 36 monthly Parquet files, about 2.1 GB
- NYC Taxi Zone lookup table (265 locations)

The input data is not included in this repository.

## Preprocessing Pipeline

The same logical pipeline was implemented in Spark and Ray:

1. Ingest the 36 monthly Parquet files.
2. Select and cast the eight common trip columns.
3. Remove rows with nulls in the key trip fields.
4. Remove exact duplicate rows.
5. Left join the Taxi Zone lookup for pickup and dropoff locations.
6. Calculate average speed with a custom Python function
   (`trip_distance / duration_hours`, null if duration is not positive,
   rounded to 4 decimals).
7. Export the result to Parquet.

Both outputs contain **128,202,540 rows**.

**One implementation difference:** Spark uses a global `dropDuplicates()`,
while Ray deduplicates exactly *within each monthly file*. This is valid for
this dataset because all 8 duplicate pairs (128,202,548 rows before dedupe,
128,202,540 after) were checked in Spark and each lies inside a single
monthly file. See the Performance Tuning section.

**How Ray Data is used:** the pipeline is built and run with `ray.data`
(`from_items`, `map_batches`, `write_parquet`), with one input item per
monthly file. The per-file work (reading the Parquet file, null filter, dedupe,
zone join, UDF) runs in PyArrow inside `map_batches`. I did the dedupe this way
because the global groupby I tried first was far too slow (numbers in the
Performance Tuning section).

## Cluster Configuration

Both frameworks were deployed with Docker on one ARM64 Ubuntu VM
(4 cores, 8 GB RAM), one cluster at a time.

| Resource | Spark | Ray |
|---|---:|---:|
| Workers | 2 | 2 |
| Worker CPU | 2 cores | 2 CPUs |
| Worker container memory | 3 GiB | 3 GiB |
| Total worker CPU | 4 | 4 |
| Total worker memory | 6 GiB | 6 GiB |

Spark 4.2.0 (PySpark). Ray 2.58.0 (Ray Data).

The container memory is 3 GiB for both. Inside the Spark workers the executor
heap is set separately to 1g (`spark.executor.memory` in `spark_clean.py`), and
the rest of the container is left for the JVM overhead and the Python workers.
Ray has no separate heap setting, so its worker processes can use the whole
container.

The cluster and network configuration was done manually. The steps and the
commands I used are in `cluster/SETUP.md`.

The two DEAD entries in `spark_master_final.png` are older registrations of the
same two worker containers (same IPs, 172.18.0.3 and 172.18.0.4, different
worker IDs) from before the workers were restarted. Only the two ALIVE workers
ran the benchmark.

## Files

```text
.
├── spark_clean.py            # PySpark pipeline
├── ray_clean.py              # Ray Data pipeline
├── plot_resources.py         # makes resource_usage.png from the table below
├── AIOPS_REPORT_3.pdf        # benchmark report
├── AI_DISCLOSURE.md          # AI usage disclosure
├── README.md
├── cluster/
│   └── SETUP.md              # how both clusters were set up
├── resource_usage.png        # peak CPU and memory per node
├── spark_master_final.png    # Spark Master UI, 2 workers
├── spark_executors.png       # Spark UI executors (4040)
├── spark_stages.png          # Spark UI stages (4040)
├── spark_jobs.png            # Spark UI jobs (4040)
├── ray_dashboard_final.png   # Ray Dashboard, cluster view
├── ray_jobs.png              # Ray Dashboard jobs
└── ray_status_resources.png  # Ray cluster resources
```

## Running

Scripts are run inside the cluster containers, with the data mounted at
`/data` and a writable `/output` folder. Clear the output folder before each
run, since Ray appends files and Spark refuses to overwrite.

```bash
# Spark (adjust the spark-submit path to your image)
docker exec spark-master /opt/spark/bin/spark-submit /output/spark_clean.py

# Ray (set USE_UDF=0 to run without the UDF)
docker exec -e USE_UDF=1 ray-head python /output/ray_clean.py
```

## Benchmark Results

Execution time is wall-clock from ingestion until the Parquet export finished.

| Framework | UDF | Runs (s) | Mean |
|---|---|---|---:|
| Spark | OFF | 197.9, 189.1, 229.4 | 205.5 s |
| Spark | ON | 492.7, 523.6, 538.0 | 518.1 s |
| Ray | OFF | 88.2, 92.3, 89.1 | 89.9 s |
| Ray | ON | 367.3, 398.8, 387.5 | 384.5 s |

In one Ray UDF-enabled run (387.5 s) Ray's memory monitor killed a worker and
retried the task; the run completed. It is included in the mean (the other
two runs alone average 383.1 s).

### Python UDF overhead (ON minus OFF)

| Framework | OFF | ON | UDF cost |
|---|---:|---:|---:|
| Spark | 205.5 s | 518.1 s | 312.6 s (2.52x) |
| Ray | 89.9 s | 384.5 s | 294.6 s (4.28x) |

The absolute UDF cost is similar in both frameworks. Ray's lower total time
comes mainly from its UDF-OFF baseline, which is partly due to its cheaper
per-file dedupe.

The UDF cost here is the difference between two end-to-end runs (UDF ON minus
UDF OFF). I did not time the UDF on its own, so this number also contains
whatever else changes when the UDF is switched on, like the extra memory
pressure in Ray.

## Resource Usage

Highest values sampled by `docker stats` in the resource-logged runs
(short spikes between samples can be missed, so true peaks may be higher):

| Node | Peak CPU | Peak Memory |
|---|---:|---:|
| Spark Master | 173.86% | 1.024 GiB |
| Spark Worker 1 | 212.06% | 1.876 GiB |
| Spark Worker 2 | 224.98% | 1.819 GiB |
| Ray Head | 46.28% | 393.3 MiB |
| Ray Worker 1 | 202.56% | 2.283 GiB |
| Ray Worker 2 | 203.37% | 2.010 GiB |

![Peak CPU and memory per node](resource_usage.png)

CPU near 200% means about two cores busy. A different Ray UDF-enabled run had a
transient spike to about 95% of the worker's memory threshold, which caused
the worker kill mentioned above.

## Output Parity

Both implementations produced:

- 128,202,540 rows
- 575,383 null `avg_speed_mph` values
- Spark mean `avg_speed_mph`: 19.626182750252756
- Ray mean `avg_speed_mph`: 19.626182750252735

The tiny difference between the means is floating-point summation order.

## Performance Tuning Note

An LLM (Claude) was used for logic translation and suggested the following
optimizations. Cluster and network setup were done manually.

- **Per-file exact deduplication in Ray** (LLM suggestion), replacing the global
  `groupby`. A global 8-column groupby on 2 files took 907.6 s (200 partitions)
  and 499.9 s (8 partitions), versus 2.3 s with no dedupe. Spark's check showed
  all 8 duplicate pairs lie within single files.
- **Zone lookup read locally per task** (LLM suggestion), since it has only
  265 rows.
- **UDF processed in 200,000-row chunks** (LLM suggestion) to reduce temporary
  memory usage.
- **Two CPUs per load/dedupe task** to limit concurrency. A large per-task
  memory reservation was removed because it only reduced parallelism.
- **Worker container memory raised to 3 GiB** for both frameworks (Ray from
  2.5 GiB, where runs had OOM kills and retries, and Spark from 2 GiB) so the
  two clusters stay equal. The Spark executor heap stayed at 1g.

All benchmark numbers come from actual runs on the configured clusters and can
be checked against the Spark UI (4040) and Ray Dashboard (8265) screenshots.

## Result

For this Python-heavy preprocessing workload, Ray was faster:

- UDF OFF: 89.9 s vs 205.5 s
- UDF ON: 384.5 s vs 518.1 s

Ray reached higher worker memory in the logged runs and had a memory-pressure
kill in one UDF run, while Spark's logged peaks were lower. Ray is the winner
on runtime for this workload.

- **AI-first:** Ray is attractive because it runs arbitrary Python directly and
  fits Python ML code, as long as workers have enough memory.
- **BI-first:** Spark remains a strong choice for structured, DataFrame/SQL
  analytics, where built-in functions avoid the Python UDF penalty.

## Limitations

- Both clusters ran on one VM, so network shuffle cost is understated.
- One dataset and three runs per setting.
- Ray's per-file dedupe is exact only because the duplicates in this dataset
  sit inside single files.
- The UDF cost is measured end to end (ON minus OFF), not timed on its own.
- `docker stats` numbers are container level and sampled, so they are not
  directly comparable between a JVM executor and Ray worker processes.

## Report

The full methodology, results, resource analysis, UDF deep-dive, tuning
discussion, cluster evidence and AI-first vs BI-first discussion are in
`AIOPS_REPORT_3.pdf`.

## AI Disclosure

AI tools were used as learning, debugging and development assistants. Details
are in `AI_DISCLOSURE.md`.

## Assignment

DA3408 A3: Spark vs. Ray, The Data Engineering Duel
