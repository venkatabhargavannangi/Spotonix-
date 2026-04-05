import logging
import json
import sqlite3
import duckdb
from dataclasses import dataclass, asdict
from typing import List, Dict, Optional, Any
from concurrent.futures import ThreadPoolExecutor, as_completed

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ==========================================
# 1. Portable Schema Definition
# ==========================================
@dataclass
class ColumnProfile:
    name: str
    physical_type: str
    unified_type: str
    is_nullable: bool
    min_val: Any = None
    max_val: Any = None
    approx_distinct_count: Optional[int] = None

@dataclass
class TableProfile:
    table_name: str
    row_count: int
    columns: List[ColumnProfile]

# ==========================================
# 2. Database Adapter Interfaces
# ==========================================
class BaseDBAdapter:
    """Abstract base class for database profiling adapters."""
    def get_tables(self) -> List[str]:
        raise NotImplementedError
    
    def profile_table(self, table_name: str, sample_pct: float) -> TableProfile:
        raise NotImplementedError

    def _map_unified_type(self, physical_type: str) -> str:
        pt_upper = str(physical_type).upper()
        if any(x in pt_upper for x in ['INT', 'DECIMAL', 'NUMERIC', 'NUMBER']): return 'NUMERIC'
        if any(x in pt_upper for x in ['VARCHAR', 'TEXT', 'CHAR', 'STRING']): return 'STRING'
        if any(x in pt_upper for x in ['FLOAT', 'DOUBLE', 'REAL']): return 'FLOAT'
        if any(x in pt_upper for x in ['TIMESTAMP', 'DATE', 'DATETIME']): return 'DATETIME'
        return 'OTHER'


class DuckDBAdapter(BaseDBAdapter):
    def __init__(self, db_path: str):
        self.conn = duckdb.connect(db_path)
        
    def get_tables(self) -> List[str]:
        result = self.conn.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()
        return [r[0] for r in result]

    def profile_table(self, table_name: str, sample_pct: float = 100.0) -> TableProfile:
        row_count = self.conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        sample_clause = f"USING SAMPLE {sample_pct}% (bernoulli)" if sample_pct < 100.0 else ""
        schema_info = self.conn.execute(f"PRAGMA table_info('{table_name}')").fetchall()
        
        columns = []
        for col in schema_info:
            col_name, phys_type, notnull = col[1], col[2], col[3]
            is_nullable = not notnull
            
            try:
                query = f"""
                    SELECT MIN({col_name}), MAX({col_name}), APPROX_COUNT_DISTINCT({col_name}) 
                    FROM {table_name} {sample_clause}
                """
                min_val, max_val, approx_distinct = self.conn.execute(query).fetchone()
            except Exception:
                min_val, max_val, approx_distinct = None, None, None

            columns.append(ColumnProfile(
                name=col_name, physical_type=phys_type, unified_type=self._map_unified_type(phys_type),
                is_nullable=is_nullable, min_val=min_val, max_val=max_val, approx_distinct_count=approx_distinct
            ))
            
        return TableProfile(table_name=table_name, row_count=row_count, columns=columns)


class SQLiteAdapter(BaseDBAdapter):
    def __init__(self, db_path: str):
        self.conn = sqlite3.connect(db_path)
        
    def get_tables(self) -> List[str]:
        cursor = self.conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
        return [r[0] for r in cursor.fetchall()]

    def profile_table(self, table_name: str, sample_pct: float = 100.0) -> TableProfile:
        cursor = self.conn.cursor()
        row_count = cursor.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        schema_info = cursor.execute(f"PRAGMA table_info('{table_name}')").fetchall()
        
        columns = []
        for col in schema_info:
            col_name, phys_type, notnull = col[1], col[2], col[3]
            
            try:
                # SQLite lacks built-in APPROX_COUNT_DISTINCT, standard COUNT(DISTINCT) used.
                # In production, custom sampling limit logic would be applied here.
                query = f"SELECT MIN({col_name}), MAX({col_name}), COUNT(DISTINCT {col_name}) FROM {table_name}"
                min_val, max_val, approx_distinct = cursor.execute(query).fetchone()
            except Exception:
                min_val, max_val, approx_distinct = None, None, None

            columns.append(ColumnProfile(
                name=col_name, physical_type=phys_type, unified_type=self._map_unified_type(phys_type),
                is_nullable=not notnull, min_val=min_val, max_val=max_val, approx_distinct_count=approx_distinct
            ))
        return TableProfile(table_name=table_name, row_count=row_count, columns=columns)

# Note: Snowflake and Databricks stubs provided to show architectural intent.
class SnowflakeAdapter(BaseDBAdapter):
    def __init__(self, connection_params: dict):
        # import snowflake.connector
        # self.conn = snowflake.connector.connect(**connection_params)
        pass

    def get_tables(self) -> List[str]:
        # Implementation would query INFORMATION_SCHEMA.TABLES
        return []

    def profile_table(self, table_name: str, sample_pct: float = 100.0) -> TableProfile:
        # Implementation would utilize Snowflake's APPROX_COUNT_DISTINCT and SAMPLE block system
        return TableProfile(table_name=table_name, row_count=0, columns=[])

# ==========================================
# 3. Concurrent Engine & Orchestration
# ==========================================
class ProfilerEngine:
    def __init__(self, adapter: BaseDBAdapter, max_workers: int = 4, sample_pct: float = 100.0):
        self.adapter = adapter
        self.max_workers = max_workers
        self.sample_pct = sample_pct

    def run(self) -> List[TableProfile]:
        tables = self.adapter.get_tables()
        profiles = []
        logging.info(f"Discovered {len(tables)} tables. Commencing profiling with {self.max_workers} workers.")
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            future_to_table = {executor.submit(self.adapter.profile_table, t, self.sample_pct): t for t in tables}
            
            for future in as_completed(future_to_table):
                table = future_to_table[future]
                try:
                    profiles.append(future.result())
                    logging.info(f"Successfully profiled: {table}")
                except Exception as exc:
                    logging.error(f"Table {table} generated an exception: {exc}")
                    
        return profiles

def save_to_json(profiles: List[TableProfile], filepath: str):
    with open(filepath, 'w') as f:
        json.dump([asdict(p) for p in profiles], f, indent=4, default=str)
    logging.info(f"Saved complete profile schema to {filepath}")
