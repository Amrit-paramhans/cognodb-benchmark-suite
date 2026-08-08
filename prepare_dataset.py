"""
Dataset Preparation Module

This script downloads and processes the SNAP Enron Email network dataset,
converting it into standardized CSV files suitable for graph database ingestion.
"""

import urllib.request
import gzip
import os
import csv
import logging
import argparse
from typing import Set, List, Tuple

# Configure standard logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

DEFAULT_URL = "https://snap.stanford.edu/data/email-Enron.txt.gz"
DEFAULT_GZ = "email-Enron.txt.gz"

def download_data(url: str, output_path: str) -> None:
    """
    Downloads the dataset from the specified URL.

    Args:
        url (str): The URL of the gzipped dataset.
        output_path (str): The local path to save the file.
    """
    logger.info(f"Downloading dataset from {url}...")
    try:
        urllib.request.urlretrieve(url, output_path)
        logger.info("Download completed successfully.")
    except Exception as e:
        logger.error(f"Failed to download dataset: {e}")
        raise

def prepare_csvs(input_gz: str, nodes_file: str, edges_file: str) -> None:
    """
    Extracts the gzipped edge list and formats it into Node and Edge CSV files.

    Args:
        input_gz (str): Path to the gzipped input file.
        nodes_file (str): Path to output the nodes CSV.
        edges_file (str): Path to output the edges CSV.
    """
    logger.info("Extracting and parsing graph data...")
    nodes: Set[str] = set()
    edges: List[Tuple[str, str]] = []
    
    try:
        with gzip.open(input_gz, 'rt') as f:
            for line in f:
                line = line.strip()
                if line.startswith("#") or not line:
                    continue
                
                parts = line.split()
                if len(parts) >= 2:
                    u, v = parts[0], parts[1]
                    nodes.add(u)
                    nodes.add(v)
                    edges.append((u, v))
    except FileNotFoundError:
        logger.error(f"Input file {input_gz} not found. Please ensure download succeeded.")
        raise
                    
    logger.info(f"Parsed {len(nodes):,} unique nodes and {len(edges):,} edges.")
    
    # Write nodes CSV
    try:
        with open(nodes_file, 'w', newline='') as nf:
            writer = csv.writer(nf)
            writer.writerow(["id"])
            for n in nodes:
                writer.writerow([n])
        logger.info(f"Successfully generated {nodes_file}")
    except IOError as e:
        logger.error(f"Failed to write {nodes_file}: {e}")
        raise
            
    # Write edges CSV
    try:
        with open(edges_file, 'w', newline='') as ef:
            writer = csv.writer(ef)
            writer.writerow(["source", "target"])
            for u, v in edges:
                writer.writerow([u, v])
        logger.info(f"Successfully generated {edges_file}")
    except IOError as e:
        logger.error(f"Failed to write {edges_file}: {e}")
        raise

def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare graph database benchmarking dataset.")
    parser.add_argument("--url", type=str, default=DEFAULT_URL, help="URL of the SNAP dataset.")
    parser.add_argument("--gz-file", type=str, default=DEFAULT_GZ, help="Local path for the gz file.")
    parser.add_argument("--nodes-file", type=str, default="nodes.csv", help="Output nodes CSV file.")
    parser.add_argument("--edges-file", type=str, default="edges.csv", help="Output edges CSV file.")
    
    args = parser.parse_args()

    if not os.path.exists(args.gz_file):
        download_data(args.url, args.gz_file)
    else:
        logger.info(f"Found {args.gz_file} locally. Skipping download phase.")
        
    prepare_csvs(args.gz_file, args.nodes_file, args.edges_file)
    logger.info("Dataset preparation phase complete.")

if __name__ == "__main__":
    main()
