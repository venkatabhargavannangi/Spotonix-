import duckdb
import os
import logging
from profiler import DuckDBAdapter, ProfilerEngine, save_to_json

def setup_demo_data(db_path: str):
    """Generates the TPC-DS 1GB dataset within DuckDB for testing."""
    if os.path.exists(db_path):
        logging.info("Demo database already exists. Skipping generation.")
        return

    logging.info("Generating TPC-DS dataset in DuckDB. This may take a moment...")
    con = duckdb.connect(db_path)
    con.execute("INSTALL tpcds;")
    con.execute("LOAD tpcds;")
    # sf=0.1 is 100MB for faster local demoing, sf=1 is 1GB.
    con.execute("CALL dsdgen(sf=0.1);") 
    con.close()
    logging.info("Data generation complete.")

if __name__ == "__main__":
    DB_FILE = 'tpcds_demo.duckdb'
    OUTPUT_FILE = 'profiler_output.json'
    
    # 1. Setup Data
    setup_demo_data(DB_FILE)
    
    # 2. Initialize Adapter
    adapter = DuckDBAdapter(DB_FILE)
    
    # 3. Configure Engine (Tune max_workers based on local CPU)
    engine = ProfilerEngine(adapter, max_workers=6, sample_pct=10.0)
    
    # 4. Execute and Save
    results = engine.run()
    save_to_json(results, OUTPUT_FILE)
    
    print(f"\nProfiling complete! Checked {len(results)} tables. Check {OUTPUT_FILE} for results.")
