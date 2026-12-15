# Cluster setup (Spark and Ray)

Both clusters run as Docker containers on one ARM64 Ubuntu VM (4 cores, 8 GB
RAM). Only one cluster was up at a time. I set up the containers, the network
and the worker registration by hand.

## Final layout

| | Spark | Ray |
|---|---|---|
| Version | 4.2.0 | 2.58.0 |
| Coordinator | `spark-master` | `ray-head` (0 CPUs, 2 GiB limit) |
| Workers | 2 | `ray-worker-1`, `ray-worker-2` |
| Per worker | 2 cores, 3 GiB container | 2 CPUs, 3 GiB container |
| Cluster total | 4 cores, 6 GiB | 4 CPUs, 6 GiB (object store 1.25 GiB) |
| UI | Master `localhost:8080`, app `localhost:4040` | Dashboard `localhost:8265` |
| Master / head address | `spark://spark-master:7077` | `ray.init(address="auto")` from inside `ray-head` |

All containers sit on one Docker network (172.18.0.x). The data folder is
mounted at `/data` and a writable folder at `/output` in every container.

## 1. Spark cluster

<!-- paste the exact docker-compose file or docker run commands you used for spark-master and the two workers -->

## 2. Ray cluster

<!-- paste the exact docker-compose file or docker run commands you used for ray-head and the two workers (ray start --head ... and ray start --address=... ) -->

## 3. Checking that both workers joined

Spark: open `http://localhost:8080` and look for 2 workers in state ALIVE
(`spark_master_final.png`).

Ray:

```bash
docker exec ray-head ray status
```

It should list 3 active nodes and 4.0 CPU, 6.00 GiB memory in total
(`ray_status_resources.png`). The Ray Dashboard Cluster tab at
`http://localhost:8265` shows the head and the 2 workers
(`ray_dashboard_final.png`).

## 4. Resource logging during the runs

```bash
docker stats ray-head ray-worker-1 ray-worker-2
```

The same was done for the Spark containers. The highest values are in the
Resource Usage table in the README.
