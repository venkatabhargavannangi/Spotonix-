# Data Profiler Utility

A highly configurable, concurrent data-profiling utility designed to scan hundreds of tables across varying database engines, persisting metadata and statistics into a unified, portable schema.

## Architecture & Design Decisions

1. **Adapter Pattern for Extensibility:** The core engine interacts with a `BaseDBAdapter`. To add a new database (like Snowflake or Databricks), engineers simply inherit from the base class and implement the query dialects. Implementations for DuckDB and SQLite are fully functional; structural stubs are provided for Snowflake and Databricks.
   
2. **Unified Portable Schema:**
   Different warehouses utilize different names for physical datatypes (e.g., `VARCHAR` vs `TEXT`). The adapters map these physical types to a unified schema (`NUMERIC`, `STRING`, `DATETIME`, `FLOAT`) ensuring downstream tools can compare table profiles across completely different engines.

3. **Concurrency & Performance:**
   Scanning hundreds of tables sequentially is a bottleneck. The `ProfilerEngine` utilizes a `ThreadPoolExecutor` to process multiple tables concurrently. Furthermore, predicate pushdown and native sampling logic (`USING SAMPLE X%` in DuckDB) are leveraged to dramatically reduce I/O on massive tables while maintaining accurate statistical approximations.

4. **Persistence:**
   Results are serialized into a heavily structured JSON format, natively supported via Python `dataclasses`.

## Assumptions
* **Credentials:** It is assumed that Snowflake/Databricks credentials will be injected via environment variables or a secure vault system in production.
* **Privileges:** The executing role must have read-access to the target tables and the `INFORMATION_SCHEMA` equivalent for the respective warehouse. 
* **Cost-Control:** For cloud data warehouses (Snowflake/Databricks), queries utilize `APPROX_COUNT_DISTINCT` to save compute costs over exact counts.

## How to Run the Demo

This project includes a demo script that automatically generates the requested TPC-DS dataset locally using DuckDB and runs the profiler against it.

1. **Install Dependencies:**
   ```bash
   pip install -r requirements.txt
