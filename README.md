# Graph Database Cloud Benchmarking

This repository contains an automated, reproducible benchmarking suite that compares **CognoDB Cloud** against three other managed graph databases (Neo4j AuraDB, Memgraph Cloud, and FalkorDB Cloud Free).

## 1. Methodology & Fairness
This benchmark was designed with strict adherence to fairness and reproducibility:
* **Uniform Query Language:** All four databases were queried using the `Cypher` (or OpenCypher) standard. 
* **Equivalent Resources:** Every database was tested on its respective Free/Starter tier to ensure hardware parity (burstable fractional vCPU, 256MB-2GB RAM).
* **Same Dataset:** All tests utilized the **SNAP Enron Email Network** (36,692 nodes, 367,662 edges).
* **Warmup & Measurement:** Read queries were preceded by a warmup loop. Each read workload was then executed 50 times sequentially to calculate stable `p50` and `p95` latencies.

### Target Platforms
1. **CognoDB Cloud (Free Tier):** 0.5 vCPU, 256MB RAM
2. **Neo4j AuraDB (Free Tier):** (Standard Neo4j Cloud specs)
3. **Memgraph Cloud (Free Tier):** 2 vCPU, 2GB RAM
4. **FalkorDB Cloud (Free Tier):** (Standard FalkorDB Cloud specs)

---

## 2. Benchmark Results

### 2.1 Ingestion Throughput (Nodes & Edges per Second)
Data was ingested in batches using standard `UNWIND ... MERGE` cypher commands. A database index `ON (n.id)` was created prior to edge insertion to optimize lookup speeds.

| Database | Nodes / Second | Edges / Second |
| :--- | :--- | :--- |
| **FalkorDB Cloud** | **24,786** | **39,742** |
| **Neo4j AuraDB** | 14,072 | 8,191 |
| **Memgraph Cloud** | 9,819 | 9,500 |
| **CognoDB Cloud** | 1,016 | 2,377 |

### 2.2 Query Latency (Read Workloads)
*Measurements are in milliseconds (ms).*

| Database | Point Lookup (p50 / p95) | 1-Hop (p50 / p95) | 2-Hop (p50 / p95) | Aggregation (p50 / p95) |
| :--- | :--- | :--- | :--- | :--- |
| **FalkorDB Cloud** | **27ms / 27ms** | **27ms / 28ms** | **27ms / 28ms** | 566ms / 584ms |
| **Neo4j AuraDB** | 77ms / 81ms | 73ms / 76ms | 75ms / 89ms | **159ms / 188ms** |
| **Memgraph Cloud** | 150ms / 165ms | 150ms / 164ms | 145ms / 146ms | 352ms / 390ms |
| **CognoDB Cloud** | 241ms / 250ms | 240ms / 274ms | 261ms / 378ms | 1685ms / 2781ms |

---

## 3. Analysis & Caveats

**1. FalkorDB Dominance in Simple Traversals**
FalkorDB (formerly RedisGraph) stores its graph internally using highly optimized sparse adjacency matrices and operates almost entirely in memory. This architectural choice explains why it crushed the competition in both Ingestion (39k edges/sec) and simple 1-Hop/2-Hop traversals (maintaining a nearly flat ~27ms latency regardless of depth). 

**2. Neo4j Wins the Aggregation Game**
While FalkorDB dominated simple traversals, Neo4j AuraDB heavily outperformed the others in the `GROUP BY` Aggregation query (`~159ms` p50). Neo4j's maturity shines here, as its execution planner is significantly better at optimizing complex aggregations and global table scans than the newer platforms.

**3. Caveat: Memgraph Cloud Connections**
Memgraph Cloud Free does not use fully verified SSL certificates for its raw IP endpoints, requiring the driver to use the `bolt+ssc://` (Self-Signed Certificate) protocol to connect successfully.

**4. Caveat: CognoDB Strict Transaction Timeouts**
During benchmarking, CognoDB's free tier exhibited very strict transaction timeouts (`context deadline exceeded`). To successfully ingest the data without the server aborting the connection, the ingestion batch size had to be carefully restricted (to ~500-1000 items per transaction). This likely contributed to its lower overall ingestion throughput (2,377 edges/sec).

---

## 4. How to Reproduce
1. Clone this repository.
2. Ensure Python 3.x is installed. Run `pip install -r requirements.txt`.
3. Create a `.env` file containing your database URIs and credentials (see `benchmark.py` for required keys).
4. Run `python prepare_dataset.py` to automatically download and parse the SNAP Enron dataset.
5. Run `python benchmark.py` to execute the suite and view results in stdout.
