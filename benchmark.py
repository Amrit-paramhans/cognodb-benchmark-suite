"""
Graph Database Cloud Benchmarking Harness

This module automates the ingestion and benchmarking of standardized datasets
across multiple managed graph database platforms including Neo4j, Memgraph,
CognoDB, and FalkorDB.
"""

import os
import time
import csv
import logging
import argparse
from typing import List, Dict, Tuple, Optional, Any
import numpy as np
from dotenv import load_dotenv
from neo4j import GraphDatabase, exceptions as neo4j_exc
from falkordb import FalkorDB
from tqdm import tqdm

load_dotenv()

# Configure standardized logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

class BenchmarkHarness:
    """
    Manages connections and workload execution for a specific graph database.
    """
    
    def __init__(self, name: str, driver_uri: str, user: str, password: str):
        self.name = name
        self.logger = logging.getLogger(self.name)
        self.driver: Optional[GraphDatabase] = None
        self.falkor_db: Optional[Any] = None
        
        self._initialize_connection(driver_uri, user, password)

    def _initialize_connection(self, driver_uri: str, user: str, password: str) -> None:
        """Initializes the appropriate driver based on the database type."""
        if "FalkorDB" in self.name:
            try:
                uri = driver_uri.replace("falkor://", "")
                host, port = uri.split(":") if ":" in uri else (uri, 6379)
                client = FalkorDB(host=host, port=int(port), username=user, password=password)
                self.falkor_db = client.select_graph("benchmark")
                self.logger.info("Connected successfully via FalkorDB driver.")
            except Exception as e:
                self.logger.error(f"Failed to initialize FalkorDB driver: {e}")
        else:
            try:
                # max_connection_lifetime mitigates stale connections on strict free tiers
                self.driver = GraphDatabase.driver(
                    driver_uri, 
                    auth=(user, password),
                    max_connection_lifetime=60
                )
                self.logger.info("Connected successfully via Neo4j Bolt driver.")
            except Exception as e:
                self.logger.error(f"Failed to initialize Neo4j driver: {e}")

    def close(self) -> None:
        """Terminates the underlying database connection."""
        if self.driver:
            self.driver.close()

    def run_cypher(self, query: str, params: Optional[Dict[str, Any]] = None) -> List[Any]:
        """
        Executes a Cypher query against the connected database.
        Includes automatic retry logic for transient network failures.
        """
        if self.falkor_db is not None:
            return self.falkor_db.query(query, params or {}).result_set
            
        if self.driver:
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    with self.driver.session() as session:
                        result = session.run(query, params or {})
                        return list(result)
                except (neo4j_exc.TransientError, neo4j_exc.ServiceUnavailable) as e:
                    if attempt == max_retries - 1:
                        raise e
                    self.logger.warning(f"Transient error caught, retrying ({attempt+1}/{max_retries})...")
                    time.sleep(1.5)
        
        raise ConnectionError(f"No active connection established for {self.name}.")

    def check_if_populated(self) -> bool:
        """Checks if the database already contains a substantial amount of data."""
        try:
            res = self.run_cypher("MATCH (n) RETURN count(n) AS c")
            if res and len(res) > 0:
                count = getattr(res[0], 'c', None)
                if count is None:
                    count = res[0][0] if isinstance(res[0], (list, tuple)) else 0
                if int(count) > 10000:
                    return True
        except Exception:
            pass
        return False

    def clear_db(self) -> None:
        """Safely clears existing graph data and provisions necessary indices."""
        self.logger.info("Clearing database...")
        try:
            self.run_cypher("MATCH (n) DETACH DELETE n")
        except Exception as e:
            self.logger.warning(f"Clear operation failed (likely Free Tier OOM limit). Ignoring: {e}")
        
        self.logger.info("Provisioning indices...")
        try:
            self.run_cypher("CREATE INDEX IF NOT EXISTS FOR (n:Node) ON (n.id)")
        except Exception:
            try:
                self.run_cypher("CREATE INDEX ON :Node(id)")
            except Exception as e:
                self.logger.warning(f"Failed to create index: {e}")

    def load_data(self, nodes_file: str, edges_file: str, batch_size: int) -> Tuple[float, float]:
        """
        Ingests node and edge data from CSV files in manageable batches.
        
        Returns:
            Tuple[float, float]: (nodes_per_second, edges_per_second)
        """
        self.logger.info("Loading nodes into database...")
        
        # Ingest Nodes
        start_time = time.time()
        nodes = []
        with open(nodes_file, 'r') as f:
            reader = csv.reader(f)
            next(reader) 
            nodes = [{"id": row[0]} for row in reader]
                
        with tqdm(total=len(nodes), desc="Nodes") as pbar:
            for i in range(0, len(nodes), batch_size):
                batch = nodes[i:i+batch_size]
                self.run_cypher("UNWIND $batch AS row CREATE (n:Node {id: row.id})", {"batch": batch})
                pbar.update(len(batch))
            
        nodes_time = time.time() - start_time
        nodes_per_sec = len(nodes) / nodes_time if nodes_time > 0 else 0.0
        
        # Ingest Edges
        self.logger.info("Loading edges into database...")
        start_time = time.time()
        edges = []
        with open(edges_file, 'r') as f:
            reader = csv.reader(f)
            next(reader)
            edges = [{"source": row[0], "target": row[1]} for row in reader]
                
        with tqdm(total=len(edges), desc="Edges") as pbar:
            for i in range(0, len(edges), batch_size):
                batch = edges[i:i+batch_size]
                self.run_cypher(
                    "UNWIND $batch AS row "
                    "MATCH (a:Node {id: row.source}) "
                    "MATCH (b:Node {id: row.target}) "
                    "CREATE (a)-[:RELATES_TO]->(b)", 
                    {"batch": batch}
                )
                pbar.update(len(batch))
            
        edges_time = time.time() - start_time
        edges_per_sec = len(edges) / edges_time if edges_time > 0 else 0.0
        
        self.logger.info(f"Ingestion Complete. Nodes/sec: {nodes_per_sec:.2f}, Edges/sec: {edges_per_sec:.2f}")
        return nodes_per_sec, edges_per_sec

    def measure_query(self, query_name: str, query: str, params: Optional[Dict[str, Any]], 
                      warmup_runs: int, measure_runs: int) -> Tuple[float, float]:
        """
        Executes a query multiple times, calculates performance percentiles, and logs the output.
        """
        self.logger.info(f"Executing Workload: {query_name}")
        latencies: List[float] = []
        
        for _ in range(warmup_runs):
            self.run_cypher(query, params)
            
        for _ in range(measure_runs):
            start = time.perf_counter()
            self.run_cypher(query, params)
            end = time.perf_counter()
            latencies.append((end - start) * 1000) 
            
        p50 = float(np.percentile(latencies, 50))
        p95 = float(np.percentile(latencies, 95))
        self.logger.info(f"Result -> p50: {p50:.2f}ms | p95: {p95:.2f}ms")
        return p50, p95

def main() -> None:
    parser = argparse.ArgumentParser(description="Graph Database Cloud Benchmarking Suite")
    parser.add_argument("--batch-size", type=int, default=2000, help="Ingestion batch size.")
    parser.add_argument("--warmup-runs", type=int, default=5, help="Number of warmup iterations.")
    parser.add_argument("--measure-runs", type=int, default=50, help="Number of measured iterations.")
    parser.add_argument("--nodes-file", type=str, default="nodes.csv", help="Path to nodes CSV.")
    parser.add_argument("--edges-file", type=str, default="edges.csv", help="Path to edges CSV.")
    
    args = parser.parse_args()

    databases = [
        {"name": "CognoDB Cloud", "uri": os.getenv("COGNO_URI"), "user": os.getenv("COGNO_USER"), "pw": os.getenv("COGNO_PASSWORD")},
        {"name": "Neo4j AuraDB", "uri": os.getenv("NEO4J_URI"), "user": os.getenv("NEO4J_USER"), "pw": os.getenv("NEO4J_PASSWORD")},
        {"name": "Memgraph Cloud", "uri": os.getenv("MEMGRAPH_URI"), "user": os.getenv("MEMGRAPH_USER"), "pw": os.getenv("MEMGRAPH_PASSWORD")},
        {"name": "FalkorDB Cloud Free", "uri": os.getenv("FALKORDB_URI"), "user": os.getenv("FALKORDB_USER"), "pw": os.getenv("FALKORDB_PASSWORD")}
    ]
    
    start_node_id = "4578" 

    for db_config in databases:
        if not db_config.get("uri"): 
            continue
            
        db = BenchmarkHarness(db_config["name"], db_config["uri"], db_config["user"], db_config["pw"])
        
        if not db.driver and not db.falkor_db:
            logging.warning(f"Skipping {db_config['name']} due to connection failure.")
            continue
            
        try:
            if db.check_if_populated():
                logging.info(f"[{db_config['name']}] Data already populated. Skipping ingestion phase.")
            else:
                db.clear_db()
                db.load_data(args.nodes_file, args.edges_file, args.batch_size)
            
            db.measure_query("Point Lookup", "MATCH (n:Node {id: $id}) RETURN n", 
                             {"id": start_node_id}, args.warmup_runs, args.measure_runs)
            db.measure_query("1-Hop Traversal", "MATCH (n:Node {id: $id})-[:RELATES_TO]->(b) RETURN count(b)", 
                             {"id": start_node_id}, args.warmup_runs, args.measure_runs)
            db.measure_query("2-Hop Traversal", "MATCH (n:Node {id: $id})-[:RELATES_TO*2]->(b) RETURN count(b)", 
                             {"id": start_node_id}, args.warmup_runs, args.measure_runs)
            db.measure_query("Aggregation", "MATCH (n:Node)-[r:RELATES_TO]->() RETURN n.id, count(r) AS rel_count ORDER BY rel_count DESC LIMIT 10", 
                             None, args.warmup_runs, args.measure_runs)
            
        except Exception as e:
            logging.error(f"Critical error benchmarking {db_config['name']}: {e}", exc_info=True)
        finally:
            db.close()
            print("\n" + "="*60 + "\n")
            
if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logging.info("Benchmarking suite manually terminated by user.")
