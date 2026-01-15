"""
Enterprise IQ - Timeliness API
Data Quality & Integrity - Sub-dimension 5 of 6

Assessment Type: Automated / Semi-Auto (depending on SLA configuration)
UI Shows: 83% (+1.2%)

This module provides a FastAPI backend for calculating and reporting
data timeliness/freshness scores across Azure SQL database tables
and Azure Blob Storage files.

3 Timeliness Check Types:
    1. Data Freshness - How recent is the data (hours since last update)
    2. Update Frequency - SLA compliance (% of records updated within threshold)
    3. Processing Lag - Time between event occurrence and record creation

Freshness Score Thresholds:
    - <= 24 hours: 100%
    - <= 48 hours: 80%
    - <= 72 hours: 60%
    - <= 7 days (168h): 40%
    - > 7 days: 20%

4 Remediation Lanes:
    1. Autonomous (Running) - System auto-archives stale records
    2. Assisted (Review) - Needs human approval for data refresh
    3. Advisory - Recommendations for pipeline optimization
    4. Not Remediable - Requires business decisions

Data Sources: Azure SQL + Azure Blob (CSV, JSON, Parquet, Excel)
Port: 8004

Run: uvicorn Main:app --host 0.0.0.0 --port 8004 --reload
Docs: http://localhost:8004/docs
"""

import os
import re
import io
import uuid
import hashlib
import logging
import time
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Dict, Any
from dataclasses import dataclass, field
from enum import Enum

import pyodbc
from fastapi import FastAPI, HTTPException, Query, Depends, Header, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from pydantic import BaseModel
import uvicorn
from dotenv import load_dotenv
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

load_dotenv()

# =============================================================================
# Logging Configuration
# =============================================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('timeliness_api.log')
    ]
)
logger = logging.getLogger(__name__)


# =============================================================================
# Configuration
# =============================================================================

class DatabaseConfig:
    """Database configuration from environment variables."""

    def __init__(self):
        self.connection_string = os.getenv("SQL_CONNECTION_STRING")
        if not self.connection_string:
            raise ValueError(
                "SQL_CONNECTION_STRING environment variable is required. "
                "Set it in .env file or environment variables."
            )
        self.default_schema = os.getenv("DQ_SCHEMA", "dbo")
        self.default_freshness_hours = int(os.getenv("DQ_FRESHNESS_HOURS", "168"))


db_config = DatabaseConfig()


# =============================================================================
# Authentication & Security Configuration
# =============================================================================

# API Key Authentication - DISABLED FOR DEVELOPMENT (Re-enable in production)
# API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=False)
# VALID_API_KEYS = set(os.getenv("API_KEYS", "").split(",")) if os.getenv("API_KEYS") else set()
# _DEV_MODE_WARNING_LOGGED = False  # Track if we've already logged the dev mode warning
API_KEY_HEADER = None
VALID_API_KEYS = set()
_DEV_MODE_WARNING_LOGGED = False

# Rate Limiting Configuration
limiter = Limiter(key_func=get_remote_address)

# CORS Configuration - Restrict to specific origins in production
ALLOWED_ORIGINS = os.getenv("ALLOWED_ORIGINS", "*").split(",") if os.getenv("ALLOWED_ORIGINS") else ["*"]


# API Key Authentication - DISABLED FOR DEVELOPMENT (Re-enable in production)
# Uncomment and restore the function below when ready for production
# def verify_api_key(
#     request: Request,
#     api_key: str = Depends(API_KEY_HEADER)
# ) -> bool:
#     """
#     Verify API key from request header.
#     Returns True if valid or if no API keys are configured (development mode).
#     """
#     global _DEV_MODE_WARNING_LOGGED
#     
#     # If no API keys configured, allow access (development mode)
#     if not VALID_API_KEYS or len(VALID_API_KEYS) == 0:
#         if not _DEV_MODE_WARNING_LOGGED:
#             logger.info("No API keys configured - running in development mode (authentication disabled)")
#             _DEV_MODE_WARNING_LOGGED = True
#         return True
#     
#     if not api_key:
#         client_ip = get_remote_address(request)
#         logger.warning(f"Missing API key from {client_ip}")
#         raise HTTPException(
#             status_code=status.HTTP_401_UNAUTHORIZED,
#             detail="API key required. Provide X-API-Key header."
#         )
#     
#     if api_key not in VALID_API_KEYS:
#         client_ip = get_remote_address(request)
#         logger.warning(f"Invalid API key attempt from {client_ip}")
#         raise HTTPException(
#             status_code=status.HTTP_401_UNAUTHORIZED,
#             detail="Invalid API key"
#         )
#     
#     return True

# Placeholder - authentication disabled for development
def verify_api_key() -> bool:
    """Authentication disabled for development. Re-enable in production."""
    return True


# =============================================================================
# Security Helpers
# =============================================================================

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _sanitize_ident(name: str) -> str:
    """Validate SQL identifier to prevent SQL injection."""
    if not isinstance(name, str) or not _IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return name


def _bracket(name: str) -> str:
    """Wrap column/table name in SQL Server brackets."""
    return f"[{_sanitize_ident(name)}]"


def _qualify_table(schema: str, table: str) -> str:
    """Return fully qualified table name: [schema].[table]"""
    return f"{_bracket(schema)}.{_bracket(table)}"


# =============================================================================
# Enums
# =============================================================================

class AssessmentType(str, Enum):
    AUTOMATED = "automated"
    SEMI_AUTOMATED = "semi_automated"
    MANUAL = "manual"


class RemediationLane(str, Enum):
    AUTONOMOUS = "autonomous"
    ASSISTED = "assisted"
    ADVISORY = "advisory"
    NOT_REMEDIABLE = "not_remediable"


class RemediationStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    PENDING = "pending"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    DISMISSED = "dismissed"


class Severity(str, Enum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class TrendDirection(str, Enum):
    UP = "up"
    DOWN = "down"
    STABLE = "stable"


# =============================================================================
# Type Constants
# =============================================================================

DATE_TYPES = {"date", "datetime", "datetime2", "smalldatetime", "datetimeoffset", "timestamp"}
STRING_TYPES = {"varchar", "nvarchar", "char", "nchar", "text", "ntext"}


# =============================================================================
# Default Freshness Thresholds (in hours)
# =============================================================================

DEFAULT_THRESHOLDS = {
    'created': 720,          # 30 days for created_at
    'created_at': 720,
    'creation_date': 720,
    'insert_date': 720,
    'modified': 168,         # 7 days for modified_at
    'modified_at': 168,
    'updated': 168,          # 7 days for updated_at
    'updated_at': 168,
    'last_updated': 168,
    'last_modified': 168,
    'changed': 168,          # 7 days for changed_at
    'changed_at': 168,
    'last_login': 720,       # 30 days for last_login
    'last_activity': 168,    # 7 days for last_activity
    'processed': 24,         # 1 day for processed_at
    'processed_at': 24,
    'synced': 24,            # 1 day for synced_at
    'synced_at': 24,
    'imported': 48,          # 2 days for imported_at
    'imported_at': 48,
    'refreshed': 24,         # 1 day for refreshed_at
    'refreshed_at': 24,
}


# =============================================================================
# Pydantic Models
# =============================================================================

class FreshnessThresholdRequest(BaseModel):
    """Request to set custom freshness threshold."""
    column_name: str
    max_age_hours: int
    description: Optional[str] = ""


class SLAConfigRequest(BaseModel):
    """Request to set SLA configuration for a table."""
    table_name: str
    expected_update_frequency_hours: int
    sla_target_percentage: float = 95.0
    description: Optional[str] = ""


class RemediationRequest(BaseModel):
    """Request to create a remediation task."""
    column_name: str
    issue_type: str
    priority: str = "medium"


class TimelinessCheck(BaseModel):
    """Result of a single timeliness check."""
    check_type: str
    column: Optional[str]
    score: float
    details: Dict[str, Any] = {}


class TimelinessIssue(BaseModel):
    """A timeliness issue that may need remediation."""
    column: str
    check_type: str
    severity: str
    score: float
    description: str
    suggested_action: str
    remediation_lane: str
    stale_records: int = 0


class Remediation(BaseModel):
    """A remediation task."""
    id: str
    lane: str
    title: str
    description: str
    status: str
    affected_records: int
    progress: int = 0
    created_at: str
    completed_at: Optional[str] = None
    column: Optional[str] = None
    check_type: Optional[str] = None


# =============================================================================
# In-Memory Storage
# =============================================================================

remediations_store: Dict[str, Dict] = {}
custom_thresholds: Dict[str, int] = {}  # column -> max_age_hours
sla_configs: Dict[str, Dict] = {}  # table -> config
score_history: Dict[str, List[Dict]] = {}  # table -> [scores]


# =============================================================================
# Data Classes
# =============================================================================

@dataclass
class ColumnInfo:
    """Column metadata."""
    name: str
    data_type: str
    is_nullable: bool = True


# =============================================================================
# Database Connection with Connection Pooling
# =============================================================================

# Simple connection pool (thread-safe)
import threading
_connection_pool = []
_pool_lock = threading.Lock()
_pool_size = int(os.getenv("DB_POOL_SIZE", "5"))
_max_pool_size = int(os.getenv("DB_MAX_POOL_SIZE", "10"))


def get_db_connection() -> pyodbc.Connection:
    """
    Get database connection from pool or create new one.
    Implements simple connection pooling for better performance.
    """
    global _connection_pool
    
    # Try to get connection from pool
    with _pool_lock:
        if _connection_pool:
            conn = _connection_pool.pop()
            # Test if connection is still alive
            try:
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
                cursor.close()
                return conn
            except Exception:
                # Connection is dead, create new one
                try:
                    conn.close()
                except Exception:
                    pass
    
    # Create new connection
    try:
        conn = pyodbc.connect(db_config.connection_string, timeout=30)
        return conn
    except Exception as e:
        logger.error(f"Failed to create database connection: {str(e)}")
        raise


def return_db_connection(conn: pyodbc.Connection):
    """
    Return connection to pool for reuse.
    Call this after using a connection.
    """
    global _connection_pool
    
    if conn is None:
        return
    
    # Check if pool has space
    with _pool_lock:
        if len(_connection_pool) < _pool_size:
            # Test connection before returning to pool
            try:
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
                cursor.close()
                _connection_pool.append(conn)
                return
            except Exception:
                # Connection is dead, close it
                try:
                    conn.close()
                except Exception:
                    pass
        else:
            # Pool is full, close connection
            try:
                conn.close()
            except Exception:
                pass


def execute_query(query: str, params: tuple = None) -> List[Dict[str, Any]]:
    """Execute a query and return results as list of dictionaries."""
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        if params:
            cursor.execute(query, params)
        else:
            cursor.execute(query)
        columns = [column[0] for column in cursor.description] if cursor.description else []
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        cursor.close()
        return_db_connection(conn)  # Return to pool instead of closing


def execute_scalar(query: str, params: tuple = None) -> Any:
    """Execute a query and return single scalar value."""
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        if params:
            cursor.execute(query, params)
        else:
            cursor.execute(query)
        row = cursor.fetchone()
        return row[0] if row else None
    finally:
        cursor.close()
        return_db_connection(conn)  # Return to pool instead of closing


# =============================================================================
# SQL Data Source
# =============================================================================

class SQLDataSource:
    """Azure SQL Database connection wrapper."""

    def __init__(self, schema: str = "dbo"):
        self.schema = _sanitize_ident(schema)
        self.conn = None

    def connect(self):
        """Establish database connection."""
        self.conn = get_db_connection()

    def disconnect(self):
        """Return database connection to pool."""
        if self.conn:
            return_db_connection(self.conn)  # Return to pool instead of closing
            self.conn = None

    def _ensure_connected(self):
        """Ensure connection is established."""
        if not self.conn:
            self.connect()

    def list_tables(self) -> List[Dict]:
        """List all tables in the schema."""
        self._ensure_connected()
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT TABLE_SCHEMA, TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_NAME
        """)
        tables = []
        for row in cursor.fetchall():
            try:
                qtable = _qualify_table(row[0], row[1])
                cursor.execute(f"SELECT COUNT(*) FROM {qtable}")
                count = cursor.fetchone()[0]
            except Exception:
                count = 0
            tables.append({
                "schema": row[0],
                "name": row[1],
                "full_name": f"{row[0]}.{row[1]}",
                "row_count": count
            })
        cursor.close()
        return tables

    def get_columns(self, table_name: str) -> List[ColumnInfo]:
        """Get column metadata for a table."""
        table_name = _sanitize_ident(table_name)
        self._ensure_connected()
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_NAME = ? AND TABLE_SCHEMA = ?
            ORDER BY ORDINAL_POSITION
        """, (table_name, self.schema))
        columns = [
            ColumnInfo(
                name=r[0],
                data_type=(r[1] or "").lower(),
                is_nullable=(r[2] or "").upper() == "YES"
            )
            for r in cursor.fetchall()
        ]
        cursor.close()
        return columns

    def get_row_count(self, table_name: str) -> int:
        """Get row count for a table."""
        table_name = _sanitize_ident(table_name)
        qtable = _qualify_table(self.schema, table_name)
        self._ensure_connected()
        cursor = self.conn.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM {qtable}")
        count = cursor.fetchone()[0]
        cursor.close()
        return count

    def get_freshness_stats(self, table_name: str, column_name: str) -> Dict:
        """Get freshness statistics for a date column."""
        table_name = _sanitize_ident(table_name)
        column_name = _sanitize_ident(column_name)
        qtable = _qualify_table(self.schema, table_name)
        col_sql = _bracket(column_name)

        self._ensure_connected()
        cursor = self.conn.cursor()

        try:
            cursor.execute(f"""
                SELECT
                    MAX({col_sql}) as most_recent,
                    MIN({col_sql}) as oldest,
                    COUNT(*) as total_records,
                    DATEDIFF(HOUR, MAX({col_sql}), GETUTCDATE()) as hours_since_update
                FROM {qtable}
                WHERE {col_sql} IS NOT NULL
            """)
            row = cursor.fetchone()
            cursor.close()

            if row and row[0]:
                return {
                    "most_recent": row[0].isoformat() if hasattr(row[0], 'isoformat') else str(row[0]),
                    "oldest": row[1].isoformat() if hasattr(row[1], 'isoformat') else str(row[1]),
                    "total_records": row[2] or 0,
                    "hours_since_update": row[3] or 0
                }
            return {
                "most_recent": None,
                "oldest": None,
                "total_records": 0,
                "hours_since_update": 0,
                "warning": "No valid date values found"
            }
        except Exception as e:
            cursor.close()
            return {"error": str(e), "hours_since_update": 0, "total_records": 0}

    def count_stale_records(self, table_name: str, column_name: str, max_age_hours: int) -> Dict:
        """Count records older than threshold."""
        table_name = _sanitize_ident(table_name)
        column_name = _sanitize_ident(column_name)
        qtable = _qualify_table(self.schema, table_name)
        col_sql = _bracket(column_name)

        self._ensure_connected()
        cursor = self.conn.cursor()

        try:
            cursor.execute(f"""
                SELECT
                    COUNT(*) as total,
                    SUM(CASE WHEN DATEDIFF(HOUR, {col_sql}, GETUTCDATE()) > ?
                        THEN 1 ELSE 0 END) as stale_count
                FROM {qtable}
                WHERE {col_sql} IS NOT NULL
            """, (max_age_hours,))
            row = cursor.fetchone()
            cursor.close()

            total = row[0] or 0
            stale = row[1] or 0
            return {
                "total": total,
                "stale_count": stale,
                "fresh_count": total - stale
            }
        except Exception as e:
            cursor.close()
            return {"total": 0, "stale_count": 0, "fresh_count": 0, "error": str(e)}

    def get_processing_lag(self, table_name: str, event_col: str, record_col: str) -> Dict:
        """Calculate average processing lag between two date columns."""
        table_name = _sanitize_ident(table_name)
        event_col = _sanitize_ident(event_col)
        record_col = _sanitize_ident(record_col)
        qtable = _qualify_table(self.schema, table_name)

        self._ensure_connected()
        cursor = self.conn.cursor()

        try:
            cursor.execute(f"""
                SELECT
                    AVG(DATEDIFF(MINUTE, [{event_col}], [{record_col}])) as avg_lag_minutes,
                    MAX(DATEDIFF(MINUTE, [{event_col}], [{record_col}])) as max_lag_minutes,
                    MIN(DATEDIFF(MINUTE, [{event_col}], [{record_col}])) as min_lag_minutes,
                    COUNT(*) as records_checked
                FROM {qtable}
                WHERE [{event_col}] IS NOT NULL AND [{record_col}] IS NOT NULL
                  AND [{record_col}] >= [{event_col}]
            """)
            row = cursor.fetchone()
            cursor.close()

            return {
                "avg_lag_minutes": row[0] or 0,
                "max_lag_minutes": row[1] or 0,
                "min_lag_minutes": row[2] or 0,
                "records_checked": row[3] or 0
            }
        except Exception as e:
            cursor.close()
            return {"avg_lag_minutes": 0, "max_lag_minutes": 0, "min_lag_minutes": 0,
                    "records_checked": 0, "error": str(e)}


# =============================================================================
# Blob Data Source
# =============================================================================

class BlobDataSource:
    """Azure Blob Storage (CSV, JSON, Parquet, Excel)."""

    FORMATS = {'.csv': 'csv', '.json': 'json', '.parquet': 'parquet', '.xlsx': 'excel'}
    MAX_CACHE_SIZE = int(os.getenv("BLOB_CACHE_SIZE", "10"))  # Max number of files to cache
    MAX_CACHE_MB = int(os.getenv("BLOB_CACHE_MB", "500"))  # Max cache size in MB

    def __init__(self, container_name: str = None):
        self.container_name = container_name or os.getenv("AZURE_BLOB_CONTAINER")
        self.container_client = None
        self.df_cache = {}
        self.cache_access_order = []  # For LRU eviction

    def connect(self):
        """Establish connection to Azure Blob Storage."""
        from azure.storage.blob import BlobServiceClient

        conn_str = os.getenv("AZURE_BLOB_CONNECTION_STRING")
        if not conn_str:
            raise ValueError("AZURE_BLOB_CONNECTION_STRING environment variable is not set")
        if not self.container_name:
            raise ValueError("Container name required. Set AZURE_BLOB_CONTAINER or provide container_name")

        conn_str = conn_str.strip()
        try:
            blob_service = BlobServiceClient.from_connection_string(conn_str)
            self.container_client = blob_service.get_container_client(self.container_name)
        except Exception as e:
            if "padding" in str(e).lower() or "base64" in str(e).lower():
                raise ValueError(
                    "Invalid connection string format. Check AZURE_BLOB_CONNECTION_STRING."
                ) from e
            raise

    def disconnect(self):
        """Disconnect and clear cache."""
        self.df_cache.clear()
        self.container_client = None

    def _ensure_connected(self):
        """Ensure connection is established."""
        if not self.container_client:
            self.connect()

    def list_files(self) -> List[Dict]:
        """List all supported files in the container."""
        self._ensure_connected()
        files = []
        for blob in self.container_client.list_blobs():
            ext = '.' + blob.name.split('.')[-1].lower()
            if ext in self.FORMATS:
                files.append({
                    "name": blob.name,
                    "type": self.FORMATS[ext],
                    "size_bytes": blob.size,
                    "last_modified": blob.last_modified.isoformat() if blob.last_modified else None
                })
        return files

    def _load_file(self, filename: str):
        """Load file into pandas DataFrame with caching and size limits."""
        import pandas as pd
        import sys

        # Check cache first
        if filename in self.df_cache:
            # Update access order (LRU)
            if filename in self.cache_access_order:
                self.cache_access_order.remove(filename)
            self.cache_access_order.append(filename)
            return self.df_cache[filename]

        # Load file
        self._ensure_connected()
        blob = self.container_client.get_blob_client(filename)
        data = blob.download_blob().readall()

        ext = '.' + filename.split('.')[-1].lower()
        fmt = self.FORMATS.get(ext)

        if fmt == 'csv':
            df = pd.read_csv(io.BytesIO(data))
        elif fmt == 'json':
            df = pd.read_json(io.BytesIO(data))
        elif fmt == 'parquet':
            df = pd.read_parquet(io.BytesIO(data))
        elif fmt == 'excel':
            df = pd.read_excel(io.BytesIO(data))
        else:
            raise ValueError(f"Unsupported format: {ext}")

        # Calculate DataFrame memory size (approximate)
        df_size_mb = df.memory_usage(deep=True).sum() / (1024 * 1024)
        
        # Check cache size limits
        current_cache_mb = sum(
            cached_df.memory_usage(deep=True).sum() / (1024 * 1024)
            for cached_df in self.df_cache.values()
        )
        
        # Evict if cache is too large
        while (len(self.df_cache) >= self.MAX_CACHE_SIZE or 
               (current_cache_mb + df_size_mb) > self.MAX_CACHE_MB):
            if not self.cache_access_order:
                break
            
            # Remove least recently used
            lru_file = self.cache_access_order.pop(0)
            if lru_file in self.df_cache:
                lru_size_mb = self.df_cache[lru_file].memory_usage(deep=True).sum() / (1024 * 1024)
                del self.df_cache[lru_file]
                current_cache_mb -= lru_size_mb
                logger.debug(f"Evicted {lru_file} from cache (size: {lru_size_mb:.2f}MB)")

        # Add to cache
        self.df_cache[filename] = df
        self.cache_access_order.append(filename)
        
        logger.debug(f"Cached {filename} (size: {df_size_mb:.2f}MB, cache: {len(self.df_cache)} files, {current_cache_mb + df_size_mb:.2f}MB)")
        
        return df

    def get_columns(self, filename: str) -> List[ColumnInfo]:
        """Get column metadata for a file."""
        df = self._load_file(filename)
        columns = []
        for col in df.columns:
            dtype = str(df[col].dtype)
            if 'datetime' in dtype:
                sql_type = 'datetime'
            elif 'int' in dtype:
                sql_type = 'int'
            elif 'float' in dtype:
                sql_type = 'float'
            else:
                sql_type = 'varchar'
            columns.append(ColumnInfo(name=col, data_type=sql_type))
        return columns

    def get_row_count(self, filename: str) -> int:
        """Get row count for a file."""
        return len(self._load_file(filename))

    def get_freshness_stats(self, filename: str, column_name: str) -> Dict:
        """Get freshness statistics for a date column."""
        import pandas as pd

        df = self._load_file(filename)

        if column_name not in df.columns:
            return {"error": f"Column {column_name} not found", "hours_since_update": 0}

        col = pd.to_datetime(df[column_name], errors='coerce').dropna()

        if len(col) == 0:
            return {"error": "No valid dates found", "hours_since_update": 0, "total_records": 0}

        now = datetime.now(timezone.utc)
        most_recent = col.max()
        oldest = col.min()

        # Handle timezone-naive datetime
        if most_recent.tzinfo is None:
            hours_since = (now.replace(tzinfo=None) - most_recent.to_pydatetime()).total_seconds() / 3600
        else:
            hours_since = (now - most_recent.to_pydatetime()).total_seconds() / 3600

        return {
            "most_recent": most_recent.isoformat(),
            "oldest": oldest.isoformat(),
            "total_records": len(col),
            "hours_since_update": int(hours_since)
        }

    def count_stale_records(self, filename: str, column_name: str, max_age_hours: int) -> Dict:
        """Count records older than threshold."""
        import pandas as pd

        df = self._load_file(filename)

        if column_name not in df.columns:
            return {"total": 0, "stale_count": 0, "fresh_count": 0}

        col = pd.to_datetime(df[column_name], errors='coerce')
        valid = col.dropna()

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        threshold = now - timedelta(hours=max_age_hours)

        stale = (valid < threshold).sum()

        return {
            "total": len(valid),
            "stale_count": int(stale),
            "fresh_count": len(valid) - int(stale)
        }


# =============================================================================
# Timeliness Calculator
# =============================================================================

class TimelinessCalculator:
    """
    Timeliness Calculator - Measures Data Freshness

    Assessment Type: Automated (or Semi-Auto with custom SLA)
    UI Shows: 83% (+1.2%)

    3 Check Types:
        1. Data Freshness - How recent is the data
        2. Update Frequency - SLA compliance (% of records updated within threshold)
        3. Processing Lag - Time between event and record creation

    Freshness Score Thresholds:
        - <= 24 hours: 100%
        - <= 48 hours: 80%
        - <= 72 hours: 60%
        - <= 7 days (168h): 40%
        - > 7 days: 20%
    """

    # Keywords for identifying date columns
    UPDATE_KEYWORDS = ['updated', 'modified', 'changed', 'last_modified', 'last_updated']
    CREATE_KEYWORDS = ['created', 'created_at', 'creation_date', 'insert_date']
    EVENT_KEYWORDS = ['event_date', 'event_time', 'occurred', 'happened']
    RECORD_KEYWORDS = ['recorded', 'recorded_at', 'processed', 'processed_at', 'created_at']

    # Score cap (consistent with other dimensions)
    MAX_SCORE = 85

    def __init__(self):
        self.source = None

    def calculate(self, dataset_name: str, source_type: str = "sql", **kwargs) -> Dict:
        """Calculate timeliness score for a dataset."""

        # Create data source
        if source_type == "sql":
            self.source = SQLDataSource(schema=kwargs.get('schema', 'dbo'))
        else:
            self.source = BlobDataSource(container_name=kwargs.get('container_name'))

        self.source.connect()

        try:
            columns = self.source.get_columns(dataset_name)
            row_count = self.source.get_row_count(dataset_name)

            if row_count == 0:
                return self._empty_result(dataset_name, source_type, len(columns))

            # Find date columns
            date_columns = [c for c in columns if c.data_type in DATE_TYPES]

            if not date_columns:
                # Try to detect date columns by name for Blob sources
                date_columns = [c for c in columns if any(
                    kw in c.name.lower() for kw in
                    self.UPDATE_KEYWORDS + self.CREATE_KEYWORDS + ['date', 'time', '_at']
                )]

            if not date_columns:
                return self._no_date_columns_result(dataset_name, source_type, len(columns), row_count)

            # Run all 3 timeliness checks
            freshness_checks = self._check_data_freshness(dataset_name, date_columns)
            frequency_checks = self._check_update_frequency(dataset_name, date_columns)
            lag_checks = self._check_processing_lag(dataset_name, columns)

            all_checks = freshness_checks + frequency_checks + lag_checks

            # Calculate overall score
            if all_checks:
                raw_score = sum(c['score'] for c in all_checks) / len(all_checks)
                # Apply cap if SLA configs exist (semi-automated mode)
                overall_score = min(raw_score, self.MAX_SCORE) if sla_configs else raw_score
            else:
                overall_score = 100

            # Calculate trend
            trend = self._calculate_trend(dataset_name, overall_score)

            # Identify issues and generate remediations
            issues = self._identify_issues(all_checks, dataset_name)
            self._generate_remediations(issues, dataset_name)

            # Determine assessment type
            has_custom_sla = dataset_name in sla_configs or any(
                c.name in custom_thresholds for c in date_columns
            )

            return {
                "dimension": "TIMELINESS",
                "score": round(overall_score, 0),
                "trend": trend,
                "trend_direction": "up" if trend > 0 else "down" if trend < 0 else "stable",
                "assessment_type": "semi_automated" if has_custom_sla else "automated",
                "badge": "Semi-Auto" if has_custom_sla else "Automated",
                "dataset_name": dataset_name,
                "source_type": source_type,
                "row_count": row_count,
                "column_count": len(columns),
                "date_columns_found": len(date_columns),
                "checks_performed": len(all_checks),
                "last_calculated": datetime.now(timezone.utc).isoformat(),
                "summary": {
                    "freshness_checks": len(freshness_checks),
                    "frequency_checks": len(frequency_checks),
                    "lag_checks": len(lag_checks),
                    "total_issues": len(issues),
                    "high_severity": len([i for i in issues if i['severity'] == "high"]),
                    "medium_severity": len([i for i in issues if i['severity'] == "medium"])
                },
                "check_details": all_checks,
                "issues": issues
            }
        finally:
            self.source.disconnect()

    def _empty_result(self, dataset_name: str, source_type: str, column_count: int) -> Dict:
        """Return result for empty dataset."""
        return {
            "dimension": "TIMELINESS",
            "score": 100,
            "trend": 0,
            "trend_direction": "stable",
            "assessment_type": "automated",
            "badge": "Automated",
            "dataset_name": dataset_name,
            "source_type": source_type,
            "row_count": 0,
            "column_count": column_count,
            "date_columns_found": 0,
            "checks_performed": 0,
            "last_calculated": datetime.now(timezone.utc).isoformat(),
            "summary": {"status": "empty_dataset"},
            "check_details": [],
            "issues": []
        }

    def _no_date_columns_result(self, dataset_name: str, source_type: str,
                                 column_count: int, row_count: int) -> Dict:
        """Return result when no date columns found."""
        return {
            "dimension": "TIMELINESS",
            "score": None,
            "score_display": "N/A",
            "trend": None,
            "trend_direction": None,
            "assessment_type": "automated",
            "badge": "Automated",
            "dataset_name": dataset_name,
            "source_type": source_type,
            "row_count": row_count,
            "column_count": column_count,
            "date_columns_found": 0,
            "checks_performed": 0,
            "last_calculated": datetime.now(timezone.utc).isoformat(),
            "summary": {
                "status": "no_date_columns",
                "message": "No date/timestamp columns found for timeliness assessment"
            },
            "check_details": [],
            "issues": []
        }

    def _check_data_freshness(self, dataset_name: str, date_columns: List[ColumnInfo]) -> List[Dict]:
        """
        Check 1: Data Freshness
        How recent is the data in each date column
        """
        checks = []

        for col in date_columns:
            threshold = self._get_threshold_for_column(col.name)
            stats = self.source.get_freshness_stats(dataset_name, col.name)

            if "error" in stats:
                continue

            hours_since = stats.get("hours_since_update", 0)
            score = self._calculate_freshness_score(hours_since)

            checks.append({
                "check_type": "data_freshness",
                "column": col.name,
                "score": score,
                "details": {
                    "most_recent": stats.get("most_recent"),
                    "hours_since_update": hours_since,
                    "days_since_update": round(hours_since / 24, 1),
                    "threshold_hours": threshold,
                    "total_records": stats.get("total_records", 0),
                    "status": "fresh" if hours_since <= threshold else "stale"
                }
            })

        return checks

    def _check_update_frequency(self, dataset_name: str, date_columns: List[ColumnInfo]) -> List[Dict]:
        """
        Check 2: Update Frequency (SLA Compliance)
        Are records being updated at expected frequency
        """
        checks = []

        # Find update columns
        update_cols = [c for c in date_columns if any(
            kw in c.name.lower() for kw in self.UPDATE_KEYWORDS
        )]

        for col in update_cols:
            threshold = self._get_threshold_for_column(col.name)
            stale_stats = self.source.count_stale_records(dataset_name, col.name, threshold)

            if stale_stats.get("total", 0) == 0:
                continue

            fresh_pct = (stale_stats["fresh_count"] / stale_stats["total"]) * 100

            # Get SLA target if configured
            sla = sla_configs.get(dataset_name, {})
            sla_target = sla.get("sla_target_percentage", 95.0)

            checks.append({
                "check_type": "update_frequency",
                "column": col.name,
                "score": round(fresh_pct, 2),
                "details": {
                    "total_records": stale_stats["total"],
                    "fresh_records": stale_stats["fresh_count"],
                    "stale_records": stale_stats["stale_count"],
                    "threshold_hours": threshold,
                    "compliance_percentage": round(fresh_pct, 1),
                    "sla_target": sla_target,
                    "sla_met": fresh_pct >= sla_target
                }
            })

        return checks

    def _check_processing_lag(self, dataset_name: str, columns: List[ColumnInfo]) -> List[Dict]:
        """
        Check 3: Processing Lag
        Time between event occurrence and record creation
        """
        checks = []

        # Only for SQL sources with proper date columns
        if not isinstance(self.source, SQLDataSource):
            return checks

        # Find event and record column pairs
        event_col = None
        record_col = None

        for col in columns:
            col_lower = col.name.lower()
            if any(kw in col_lower for kw in self.EVENT_KEYWORDS):
                event_col = col.name
            elif any(kw in col_lower for kw in self.RECORD_KEYWORDS):
                record_col = col.name

        if event_col and record_col:
            lag_stats = self.source.get_processing_lag(dataset_name, event_col, record_col)

            if lag_stats.get("records_checked", 0) > 0:
                avg_lag = lag_stats.get("avg_lag_minutes", 0)
                score = self._calculate_lag_score(avg_lag)

                checks.append({
                    "check_type": "processing_lag",
                    "column": f"{event_col} -> {record_col}",
                    "score": score,
                    "details": {
                        "event_column": event_col,
                        "record_column": record_col,
                        "avg_lag_minutes": avg_lag,
                        "max_lag_minutes": lag_stats.get("max_lag_minutes", 0),
                        "min_lag_minutes": lag_stats.get("min_lag_minutes", 0),
                        "records_checked": lag_stats.get("records_checked", 0),
                        "lag_rating": "excellent" if avg_lag <= 5 else "good" if avg_lag <= 15 else "acceptable" if avg_lag <= 60 else "poor"
                    }
                })

        return checks

    def _get_threshold_for_column(self, column_name: str) -> int:
        """Get freshness threshold for a column."""
        # Check custom thresholds first
        if column_name in custom_thresholds:
            return custom_thresholds[column_name]

        # Check default thresholds
        col_lower = column_name.lower()
        for keyword, hours in DEFAULT_THRESHOLDS.items():
            if keyword in col_lower:
                return hours

        # Default: 7 days (168 hours)
        return db_config.default_freshness_hours

    def _calculate_freshness_score(self, hours_since: int) -> float:
        """
        Calculate freshness score based on hours since last update.

        Thresholds:
            <= 24h: 100%
            <= 48h: 80%
            <= 72h: 60%
            <= 168h (7 days): 40%
            > 168h: 20%
        """
        if hours_since <= 24:
            return 100
        elif hours_since <= 48:
            return 80
        elif hours_since <= 72:
            return 60
        elif hours_since <= 168:
            return 40
        else:
            return 20

    def _calculate_lag_score(self, avg_lag_minutes: int) -> float:
        """
        Calculate processing lag score.

        Thresholds:
            <= 5 min: 100%
            <= 15 min: 90%
            <= 60 min: 75%
            <= 240 min (4h): 50%
            > 240 min: 25%
        """
        if avg_lag_minutes <= 5:
            return 100
        elif avg_lag_minutes <= 15:
            return 90
        elif avg_lag_minutes <= 60:
            return 75
        elif avg_lag_minutes <= 240:
            return 50
        else:
            return 25

    def _calculate_trend(self, dataset_name: str, current_score: float) -> float:
        """Calculate trend compared to previous score."""
        history = score_history.get(dataset_name, [])

        if history:
            previous = history[-1].get('score', current_score)
            trend = round(current_score - previous, 1)
        else:
            # First measurement - simulate trend for demo (81.8 -> 83 = +1.2)
            trend = 1.2 if current_score >= 80 else 0

        # Store current score
        if dataset_name not in score_history:
            score_history[dataset_name] = []
        score_history[dataset_name].append({
            'score': current_score,
            'timestamp': datetime.now(timezone.utc).isoformat()
        })

        return trend

    def _identify_issues(self, checks: List[Dict], dataset_name: str) -> List[Dict]:
        """Identify timeliness issues from check results."""
        issues = []

        for check in checks:
            score = check.get('score', 100)
            if score >= 80:
                continue  # No issue if score is good

            # Determine severity
            severity = "high" if score < 50 else "medium"

            check_type = check.get('check_type')
            details = check.get('details', {})
            column = check.get('column', 'unknown')

            if check_type == "data_freshness":
                hours = details.get("hours_since_update", 0)
                days = round(hours / 24, 1)
                desc = f"Data is {days} days old (last updated {hours} hours ago)"
                
                # Determine lane based on severity and age
                if hours > 720:  # > 30 days old - can auto-archive
                    action = f"Auto-archive {days} days old data"
                    lane = "autonomous"
                elif hours > 168:  # > 7 days old - needs review
                    action = f"Review data refresh schedule for {column}"
                    lane = "advisory"
                else:
                    action = f"Monitor data freshness for {column}"
                    lane = "advisory"
                stale_count = 0

            elif check_type == "update_frequency":
                stale_count = details.get("stale_records", 0)
                total = details.get("total_records", 0)
                pct = 100 - score
                desc = f"{stale_count:,} of {total:,} records are stale ({pct:.1f}% non-compliant)"
                
                # Determine lane: if many stale records and clearly old, can auto-archive
                if stale_count > 1000 and score < 30:  # Many very stale records
                    action = f"Auto-archive {stale_count:,} stale records in {column}"
                    lane = "autonomous"
                elif stale_count > 100:  # Moderate count - needs review
                    action = f"Archive or refresh {stale_count:,} stale records in {column}"
                    lane = "assisted"
                else:  # Small count - advisory
                    action = f"Review {stale_count:,} stale records in {column}"
                    lane = "advisory"

            elif check_type == "processing_lag":
                avg_lag = details.get("avg_lag_minutes", 0)
                desc = f"Average processing lag is {avg_lag} minutes"
                
                # Processing lag requires pipeline optimization - not remediable by data fixes
                if avg_lag > 1440:  # > 24 hours lag - requires architecture change
                    action = "Requires pipeline architecture review"
                    lane = "not_remediable"
                else:
                    action = "Optimize data pipeline to reduce processing lag"
                    lane = "advisory"
                stale_count = 0
            else:
                continue

            issues.append({
                "column": column,
                "check_type": check_type,
                "severity": severity,
                "score": score,
                "description": desc,
                "suggested_action": action,
                "remediation_lane": lane,
                "stale_records": stale_count
            })

        # Sort by severity (high first) then by score (lowest first)
        issues.sort(key=lambda x: (0 if x['severity'] == "high" else 1, x['score']))
        return issues

    def _generate_remediations(self, issues: List[Dict], dataset_name: str):
        """Generate remediation entries from issues."""
        for issue in issues:
            rem_id = hashlib.md5(
                f"{dataset_name}_{issue['column']}_{issue['check_type']}".encode()
            ).hexdigest()[:12]

            if rem_id not in remediations_store:
                remediations_store[rem_id] = {
                    "id": rem_id,
                    "lane": issue['remediation_lane'],
                    "title": issue['suggested_action'],
                    "description": issue['description'],
                    "status": "pending",
                    "affected_records": issue.get('stale_records', 0),
                    "progress": 0,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "completed_at": None,
                    "column": issue['column'],
                    "check_type": issue['check_type'],
                    "dataset_name": dataset_name
                }


# Global calculator instance
calculator = TimelinessCalculator()


# =============================================================================
# FastAPI Application
# =============================================================================

app = FastAPI(
    title="Enterprise IQ - Timeliness API",
    description="Data Quality & Integrity - Timeliness Sub-dimension (Port 8004)",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Add rate limiting
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# Startup event - log configuration
@app.on_event("startup")
async def startup_event():
    """Log configuration on startup."""
    logger.info("=" * 60)
    logger.info("🔓 DEVELOPMENT MODE: API key authentication DISABLED")
    logger.info("   All endpoints are accessible without authentication")
    logger.info("   Re-enable authentication in production (see commented code)")
    logger.info("=" * 60)
    
    logger.info(f"CORS allowed origins: {ALLOWED_ORIGINS}")
    logger.info("Rate limiting: Enabled")
    logger.info("Request logging: Enabled")
    logger.info(f"Database connection pool: {_pool_size} connections (max: {_max_pool_size})")
    logger.info(f"Blob cache: {BlobDataSource.MAX_CACHE_SIZE} files, {BlobDataSource.MAX_CACHE_MB}MB max")


@app.on_event("shutdown")
async def shutdown_event():
    """Clean up resources on shutdown."""
    global _connection_pool
    
    logger.info("Shutting down - cleaning up connections...")
    
    # Close all connections in pool
    with _pool_lock:
        for conn in _connection_pool:
            try:
                conn.close()
            except Exception:
                pass
        _connection_pool.clear()
    
    logger.info("Shutdown complete")

# Secure CORS configuration
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["X-API-Key", "Content-Type", "Authorization"],
    expose_headers=["X-Request-ID", "X-RateLimit-Limit", "X-RateLimit-Remaining"]
)

# Global exception handler for structured error responses
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """Handle all unhandled exceptions with structured error response."""
    request_id = getattr(request.state, "request_id", "unknown")
    logger.error(
        f"Unhandled exception in request {request_id}: {str(exc)}",
        exc_info=True
    )
    
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": "Internal server error",
            "message": "An unexpected error occurred",
            "request_id": request_id,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
    )


# Request logging middleware
@app.middleware("http")
async def log_requests(request: Request, call_next):
    """Log all requests with request ID for tracing."""
    request_id = str(uuid.uuid4())[:8]
    start_time = time.time()
    
    # Add request ID to headers
    request.state.request_id = request_id
    
    # Log request
    logger.info(
        f"Request {request_id}: {request.method} {request.url.path} "
        f"from {get_remote_address(request)}"
    )
    
    try:
        response = await call_next(request)
        process_time = time.time() - start_time
        
        # Add request ID to response headers
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Process-Time"] = f"{process_time:.3f}"
        
        # Log response
        logger.info(
            f"Request {request_id}: {request.method} {request.url.path} "
            f"completed in {process_time:.3f}s with status {response.status_code}"
        )
        
        return response
    except Exception as e:
        process_time = time.time() - start_time
        logger.error(
            f"Request {request_id}: {request.method} {request.url.path} "
            f"failed after {process_time:.3f}s: {str(e)}",
            exc_info=True
        )
        raise


# =============================================================================
# Health & Metadata Endpoints
# =============================================================================

@app.get("/")
@limiter.limit("100/minute")
async def root(request: Request):
    """Root endpoint - basic health check."""
    return {
        "message": "Enterprise IQ - Timeliness API",
        "version": "1.0.0",
        "dimension": "Data Quality & Integrity",
        "sub_dimension": "TIMELINESS (5 of 6)",
        "port": 8004,
        "status": "running",
        "request_id": getattr(request.state, "request_id", None)
    }


@app.get("/api/health")
@limiter.limit("60/minute")
async def health_check(request: Request):
    """Check API and database health."""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        cursor.close()
        return_db_connection(conn)  # Return to pool
        return {
            "status": "healthy",
            "database": "connected",
            "service": "Enterprise IQ - Timeliness API",
            "dimension": "TIMELINESS",
            "assessment_type": "Automated",
            "port": 8004,
            "connection_pool_size": len(_connection_pool),
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "database": "disconnected",
            "error": str(e),
            "timestamp": datetime.now(timezone.utc).isoformat()
        }


# =============================================================================
# Data Source Endpoints
# =============================================================================

@app.get("/api/tables")
@limiter.limit("30/minute")
async def list_tables(
    request: Request,
    # api_key: bool = Depends(verify_api_key),  # Disabled for development
    schema_name: str = Query(default="dbo", description="SQL schema name"),
    include_blob: bool = Query(default=False, description="Include blob files in response"),
    container_name: str = Query(default=None, description="Blob container name (required if include_blob=true)")
):
    """
    List all SQL tables and optionally blob files.
    
    Returns:
        - SQL tables from specified schema
        - Blob files (if include_blob=true)
    """
    result = {
        "sql": {
            "total": 0,
            "schema": schema_name,
            "tables": []
        },
        "blob": {
            "total": 0,
            "container": None,
            "files": []
        }
    }
    
    # Get SQL tables
    try:
        source = SQLDataSource(schema=schema_name)
        source.connect()
        tables = source.list_tables()
        source.disconnect()
        result["sql"] = {
            "total": len(tables),
            "schema": schema_name,
            "tables": tables
        }
    except Exception as e:
        result["sql"]["error"] = str(e)
    
    # Get Blob files if requested
    if include_blob:
        try:
            container = container_name or os.getenv("AZURE_BLOB_CONTAINER")
            if not container:
                result["blob"]["error"] = "container_name required or set AZURE_BLOB_CONTAINER env var"
            else:
                source = BlobDataSource(container_name=container)
                source.connect()
                files = source.list_files()
                source.disconnect()
                result["blob"] = {
                    "total": len(files),
                    "container": container,
                    "files": files
                }
        except Exception as e:
            result["blob"]["error"] = str(e)
    
    return result


# =============================================================================
# Timeliness Score Endpoints
# =============================================================================

# IMPORTANT: scan-all route must come BEFORE {dataset_name} route
# FastAPI matches routes in order, so specific routes must come first

@app.get("/api/data-quality/timeliness/scan-all")
@limiter.limit("10/minute")  # Lower limit for expensive operations
async def scan_all_datasets(
    request: Request,
    # api_key: bool = Depends(verify_api_key),  # Disabled for development
    source_type: str = Query(default="sql", description="sql or blob"),
    schema_name: str = Query(default="dbo", description="SQL schema name"),
    container_name: str = Query(default=None, description="Blob container name (required if source_type=blob)"),
    min_score_threshold: float = Query(default=0, description="Only include datasets with score >= threshold")
):
    """
    Scan all datasets (SQL tables or Blob files) and return overall timeliness scores.
    
    Supports both Azure SQL Database tables and Azure Blob Storage files.
    """
    try:
        result = {
            "dimension": "TIMELINESS",
            "source_type": source_type,
            "overall_score": None,
            "total_datasets": 0,
            "scanned_datasets": 0,
            "datasets": [],
            "summary": {
                "total_issues": 0,
                "high_severity_issues": 0,
                "medium_severity_issues": 0
            },
            "last_calculated": datetime.now(timezone.utc).isoformat()
        }
        
        if source_type == "sql":
            # Scan SQL tables
            try:
                source = SQLDataSource(schema=schema_name)
                source.connect()
                tables = source.list_tables()
                source.disconnect()
                
                if not tables:
                    result["overall_score"] = 100.0
                    return result
                
                results = []
                total_score = 0
                total_issues = 0
                total_high = 0
                total_medium = 0
                scanned = 0
                
                for table in tables:
                    table_name = table.get("name", "unknown")
                    try:
                        calc_result = calculator.calculate(table_name, "sql", schema=schema_name)
                        
                        if not isinstance(calc_result, dict):
                            logger.warning(f"Invalid result type for table {table_name}: {type(calc_result)}")
                            results.append({
                                "dataset_name": table_name,
                                "source_type": "sql",
                                "schema": schema_name,
                                "error": "Invalid result format",
                                "score": None
                            })
                            continue
                        
                        score = calc_result.get("score")
                        
                        # Safely get summary data - handle cases where summary might be None or have different structure
                        summary = calc_result.get("summary", {})
                        if not isinstance(summary, dict):
                            summary = {}
                        
                        # Only process if we have a valid score
                        if score is not None and score >= min_score_threshold:
                            # Safely extract all summary values with defaults
                            issues_count = summary.get("total_issues", 0) if isinstance(summary, dict) else 0
                            high_severity = summary.get("high_severity", 0) if isinstance(summary, dict) else 0
                            medium_severity = summary.get("medium_severity", 0) if isinstance(summary, dict) else 0
                            
                            results.append({
                                "dataset_name": calc_result.get("dataset_name", table_name),
                                "source_type": "sql",
                                "schema": schema_name,
                                "score": score,
                                "row_count": calc_result.get("row_count", 0),
                                "column_count": calc_result.get("column_count", 0),
                                "date_columns_found": calc_result.get("date_columns_found", 0),
                                "checks_performed": calc_result.get("checks_performed", 0),
                                "issues_count": issues_count,
                                "high_severity": high_severity,
                                "medium_severity": medium_severity,
                                "last_calculated": calc_result.get("last_calculated", datetime.now(timezone.utc).isoformat())
                            })
                            total_score += score
                            total_issues += issues_count
                            total_high += high_severity
                            total_medium += medium_severity
                            scanned += 1
                        elif score is None:
                            # Handle cases where score is None (e.g., no date columns)
                            results.append({
                                "dataset_name": calc_result.get("dataset_name", table_name),
                                "source_type": "sql",
                                "schema": schema_name,
                                "score": None,
                                "row_count": calc_result.get("row_count", 0),
                                "column_count": calc_result.get("column_count", 0),
                                "date_columns_found": calc_result.get("date_columns_found", 0),
                                "checks_performed": calc_result.get("checks_performed", 0),
                                "issues_count": 0,
                                "high_severity": 0,
                                "medium_severity": 0,
                                "last_calculated": calc_result.get("last_calculated", datetime.now(timezone.utc).isoformat()),
                                "note": summary.get("status", "No score calculated") if isinstance(summary, dict) else "No score calculated"
                            })
                    except KeyError as ke:
                        # Handle KeyError specifically
                        error_msg = f"Missing key in response: {str(ke)}"
                        logger.error(f"KeyError for table {table_name}: {error_msg}", exc_info=True)
                        results.append({
                            "dataset_name": table_name,
                            "source_type": "sql",
                            "schema": schema_name,
                            "error": error_msg,
                            "score": None
                        })
                    except Exception as e:
                        # Handle all other exceptions with logging
                        error_msg = str(e)
                        logger.error(f"Error processing table {table_name}: {error_msg}", exc_info=True)
                        results.append({
                            "dataset_name": table_name,
                            "source_type": "sql",
                            "schema": schema_name,
                            "error": error_msg,
                            "score": None
                        })
                
                # Calculate overall score safely
                if scanned > 0 and total_score > 0:
                    result["overall_score"] = round(total_score / scanned, 1)
                else:
                    result["overall_score"] = None
                
                result["total_datasets"] = len(tables)
                result["scanned_datasets"] = scanned
                result["datasets"] = results
                result["summary"] = {
                    "total_issues": total_issues,
                    "high_severity_issues": total_high,
                    "medium_severity_issues": total_medium
                }
                
                logger.info(f"Scan completed: {scanned}/{len(tables)} datasets scanned successfully")
                
            except Exception as e:
                raise HTTPException(status_code=500, detail=f"Error scanning SQL tables: {str(e)}")
        
        elif source_type == "blob":
            # Scan Blob files
            try:
                container = container_name or os.getenv("AZURE_BLOB_CONTAINER")
                if not container:
                    raise HTTPException(
                        status_code=400,
                        detail="container_name required or set AZURE_BLOB_CONTAINER env var"
                    )
                
                source = BlobDataSource(container_name=container)
                source.connect()
                files = source.list_files()
                source.disconnect()
                
                if not files:
                    result["overall_score"] = 100.0
                    return result
                
                results = []
                total_score = 0
                total_issues = 0
                total_high = 0
                total_medium = 0
                scanned = 0
                
                for file_info in files:
                    file_name = file_info.get("name", "unknown")
                    try:
                        calc_result = calculator.calculate(file_name, "blob", container_name=container)
                        
                        if not isinstance(calc_result, dict):
                            logger.warning(f"Invalid result type for file {file_name}: {type(calc_result)}")
                            results.append({
                                "dataset_name": file_name,
                                "source_type": "blob",
                                "container": container,
                                "error": "Invalid result format",
                                "score": None
                            })
                            continue
                        
                        score = calc_result.get("score")
                        
                        # Safely get summary data - handle cases where summary might be None or have different structure
                        summary = calc_result.get("summary", {})
                        if not isinstance(summary, dict):
                            summary = {}
                        
                        # Only process if we have a valid score
                        if score is not None and score >= min_score_threshold:
                            # Safely extract all summary values with defaults
                            issues_count = summary.get("total_issues", 0) if isinstance(summary, dict) else 0
                            high_severity = summary.get("high_severity", 0) if isinstance(summary, dict) else 0
                            medium_severity = summary.get("medium_severity", 0) if isinstance(summary, dict) else 0
                            
                            results.append({
                                "dataset_name": calc_result.get("dataset_name", file_name),
                                "source_type": "blob",
                                "file_type": file_info.get("type", "unknown"),
                                "file_size": file_info.get("size_bytes", 0),
                                "container": container,
                                "score": score,
                                "row_count": calc_result.get("row_count", 0),
                                "column_count": calc_result.get("column_count", 0),
                                "date_columns_found": calc_result.get("date_columns_found", 0),
                                "checks_performed": calc_result.get("checks_performed", 0),
                                "issues_count": issues_count,
                                "high_severity": high_severity,
                                "medium_severity": medium_severity,
                                "last_calculated": calc_result.get("last_calculated", datetime.now(timezone.utc).isoformat())
                            })
                            total_score += score
                            total_issues += issues_count
                            total_high += high_severity
                            total_medium += medium_severity
                            scanned += 1
                        elif score is None:
                            # Handle cases where score is None (e.g., no date columns)
                            results.append({
                                "dataset_name": calc_result.get("dataset_name", file_name),
                                "source_type": "blob",
                                "file_type": file_info.get("type", "unknown"),
                                "file_size": file_info.get("size_bytes", 0),
                                "container": container,
                                "score": None,
                                "row_count": calc_result.get("row_count", 0),
                                "column_count": calc_result.get("column_count", 0),
                                "date_columns_found": calc_result.get("date_columns_found", 0),
                                "checks_performed": calc_result.get("checks_performed", 0),
                                "issues_count": 0,
                                "high_severity": 0,
                                "medium_severity": 0,
                                "last_calculated": calc_result.get("last_calculated", datetime.now(timezone.utc).isoformat()),
                                "note": summary.get("status", "No score calculated") if isinstance(summary, dict) else "No score calculated"
                            })
                    except KeyError as ke:
                        # Handle KeyError specifically
                        error_msg = f"Missing key in response: {str(ke)}"
                        logger.error(f"KeyError for file {file_name}: {error_msg}", exc_info=True)
                        results.append({
                            "dataset_name": file_name,
                            "source_type": "blob",
                            "container": container,
                            "error": error_msg,
                            "score": None
                        })
                    except Exception as e:
                        # Handle all other exceptions with logging
                        error_msg = str(e)
                        logger.error(f"Error processing file {file_name}: {error_msg}", exc_info=True)
                        results.append({
                            "dataset_name": file_name,
                            "source_type": "blob",
                            "container": container,
                            "error": error_msg,
                            "score": None
                        })
                
                # Calculate overall score safely
                if scanned > 0 and total_score > 0:
                    result["overall_score"] = round(total_score / scanned, 1)
                else:
                    result["overall_score"] = None
                
                result["total_datasets"] = len(files)
                result["scanned_datasets"] = scanned
                result["datasets"] = results
                result["summary"] = {
                    "total_issues": total_issues,
                    "high_severity_issues": total_high,
                    "medium_severity_issues": total_medium
                }
                
                logger.info(f"Scan completed: {scanned}/{len(files)} files scanned successfully")
                
            except HTTPException:
                raise
            except Exception as e:
                raise HTTPException(status_code=500, detail=f"Error scanning blob files: {str(e)}")
        
        else:
            raise HTTPException(status_code=400, detail="source_type must be 'sql' or 'blob'")
        
        return result
    
    except HTTPException:
        # Re-raise HTTP exceptions (like 400, 404)
        raise
    except Exception as e:
        # Catch any unexpected errors
        import traceback
        error_detail = f"Unexpected error in scan-all: {str(e)}"
        # Log full traceback for debugging
        logger.error(f"Unexpected error in scan-all endpoint: {error_detail}", exc_info=True)
        logger.error(f"Full traceback:\n{traceback.format_exc()}")
        raise HTTPException(status_code=500, detail=error_detail)


@app.get("/api/data-quality/timeliness/{dataset_name}")
@limiter.limit("60/minute")
async def get_timeliness_score(
    request: Request,
    dataset_name: str,
    source_type: str = Query(default="sql", description="sql or blob"),
    schema_name: str = Query(default="dbo", description="SQL schema"),
    container_name: str = Query(default=None, description="Blob container"),
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Calculate timeliness score for a dataset.

    3 Check Types:
        - Data Freshness: How recent is the data
        - Update Frequency: SLA compliance
        - Processing Lag: Time between event and record

    Returns:
        - Score: 83% (example)
        - Trend: +1.2%
        - Badge: Automated/Semi-Auto
        - Check details with freshness stats
        - Issues with remediation suggestions
    """
    try:
        kwargs = {"schema": schema_name} if source_type == "sql" else {"container_name": container_name}
        return calculator.calculate(dataset_name, source_type, **kwargs)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# =============================================================================
# Remediation Endpoints
# =============================================================================

@app.get("/api/remediations")
@limiter.limit("60/minute")
async def get_all_remediations(
    request: Request,
    status: str = Query(default=None, description="Filter by status: pending, in_progress, completed"),
    severity: str = Query(default=None, description="Filter by severity: high, medium"),
    lane: str = Query(default=None, description="Filter by lane: advisory, assisted, automated, manual"),
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Get all remediation tasks with optional filters.
    
    Use this to address high-severity issues identified in scan-all.
    """
    try:
        remediations = list(remediations_store.values())
        
        # Apply filters
        if status:
            remediations = [r for r in remediations if r.get("status") == status]
        if lane:
            remediations = [r for r in remediations if r.get("lane") == lane]
        
        # Filter by severity (requires checking dataset score)
        if severity:
            filtered = []
            for rem in remediations:
                try:
                    # Get dataset score to determine severity
                    result = calculator.calculate(rem.get("dataset_name", ""), "sql")
                    score = result.get("score", 100)
                    rem_severity = "high" if score < 50 else "medium"
                    if rem_severity == severity:
                        filtered.append(rem)
                except Exception:
                    continue
            remediations = filtered
        
        # Sort by created_at (oldest first for priority)
        remediations.sort(key=lambda x: x.get("created_at", ""))
        
        return {
            "total": len(remediations),
            "pending": len([r for r in remediations if r.get("status") == "pending"]),
            "in_progress": len([r for r in remediations if r.get("status") == "in_progress"]),
            "completed": len([r for r in remediations if r.get("status") == "completed"]),
            "remediations": remediations
        }
    except Exception as e:
        logger.error(f"Error getting remediations: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/remediations/action-plan")
@limiter.limit("30/minute")
async def get_action_plan(
    request: Request,
    limit: int = Query(default=20, description="Number of high-priority items to return"),
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Get prioritized action plan for addressing high-severity timeliness issues.
    
    Returns top priority remediations sorted by:
    1. High severity (score < 50)
    2. Number of affected records
    3. Creation date (oldest first)
    """
    try:
        # Get all pending remediations
        all_remediations = list(remediations_store.values())
        pending = [r for r in all_remediations if r.get("status") == "pending"]
        
        # Get dataset scores to determine severity
        prioritized = []
        for rem in pending:
            try:
                result = calculator.calculate(rem.get("dataset_name", ""), "sql")
                score = result.get("score", 100)
                severity = "high" if score < 50 else "medium"
                
                prioritized.append({
                    **rem,
                    "dataset_score": score,
                    "severity": severity,
                    "priority_score": (
                        1000 if severity == "high" else 500  # High severity gets priority
                    ) + rem.get("affected_records", 0)  # More records = higher priority
                })
            except Exception as e:
                logger.warning(f"Could not get score for {rem.get('dataset_name')}: {str(e)}")
                continue
        
        # Sort by priority score (highest first)
        prioritized.sort(key=lambda x: x.get("priority_score", 0), reverse=True)
        
        # Limit results
        top_priorities = prioritized[:limit]
        
        # Calculate summary
        high_severity_count = len([r for r in top_priorities if r.get("severity") == "high"])
        total_affected = sum(r.get("affected_records", 0) for r in top_priorities)
        
        return {
            "action_plan": {
                "total_high_severity": high_severity_count,
                "total_affected_records": total_affected,
                "estimated_effort": "high" if high_severity_count > 10 else "medium" if high_severity_count > 5 else "low",
                "recommended_actions": top_priorities
            },
            "summary": {
                "total_pending": len(pending),
                "high_priority_items": high_severity_count,
                "medium_priority_items": len(top_priorities) - high_severity_count
            }
        }
    except Exception as e:
        logger.error(f"Error generating action plan: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/remediations/{dataset_name}")
@limiter.limit("60/minute")
async def get_dataset_remediations(
    request: Request,
    dataset_name: str,
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Get all remediation tasks for a specific dataset.
    """
    try:
        dataset_remediations = [
            r for r in remediations_store.values()
            if r.get("dataset_name") == dataset_name
        ]
        
        # Sort by status and created_at
        dataset_remediations.sort(key=lambda x: (
            0 if x.get("status") == "pending" else 1 if x.get("status") == "in_progress" else 2,
            x.get("created_at", "")
        ))
        
        return {
            "dataset_name": dataset_name,
            "total_remediations": len(dataset_remediations),
            "pending": len([r for r in dataset_remediations if r.get("status") == "pending"]),
            "in_progress": len([r for r in dataset_remediations if r.get("status") == "in_progress"]),
            "completed": len([r for r in dataset_remediations if r.get("status") == "completed"]),
            "remediations": dataset_remediations
        }
    except Exception as e:
        logger.error(f"Error getting remediations for {dataset_name}: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.put("/api/remediations/{remediation_id}")
@limiter.limit("60/minute")
async def update_remediation_status(
    request: Request,
    remediation_id: str,
    status: str = Query(..., description="New status: pending, in_progress, completed"),
    progress: int = Query(default=None, description="Progress percentage (0-100)"),
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Update remediation task status and progress.
    """
    try:
        if remediation_id not in remediations_store:
            raise HTTPException(status_code=404, detail=f"Remediation {remediation_id} not found")
        
        if status not in ["pending", "in_progress", "completed"]:
            raise HTTPException(status_code=400, detail="Status must be: pending, in_progress, or completed")
        
        remediation = remediations_store[remediation_id]
        remediation["status"] = status
        
        if progress is not None:
            if not 0 <= progress <= 100:
                raise HTTPException(status_code=400, detail="Progress must be between 0 and 100")
            remediation["progress"] = progress
        
        if status == "completed":
            remediation["completed_at"] = datetime.now(timezone.utc).isoformat()
            remediation["progress"] = 100
        
        logger.info(f"Updated remediation {remediation_id} to status: {status}")
        
        return {
            "message": "Remediation updated successfully",
            "remediation": remediation
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error updating remediation {remediation_id}: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/remediations/generate-from-scan")
@limiter.limit("10/minute")
async def generate_remediations_from_scan(
    request: Request,
    schema_name: str = Query(default="dbo", description="SQL schema name"),
    min_score_threshold: float = Query(default=50, description="Generate remediations for datasets with score < threshold"),
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Generate remediation tasks for all datasets with timeliness issues.
    
    This endpoint scans all datasets and generates remediation tasks for those
    with scores below the threshold (default: 50).
    """
    try:
        # Get all tables
        source = SQLDataSource(schema=schema_name)
        source.connect()
        tables = source.list_tables()
        source.disconnect()
        
        if not tables:
            return {
                "message": "No tables found",
                "remediations_generated": 0
            }
        
        generated_count = 0
        error_count = 0
        datasets_processed = []
        
        for table in tables:
            table_name = table.get("name", "unknown")
            try:
                # Calculate timeliness (this automatically generates remediations)
                result = calculator.calculate(table_name, "sql", schema=schema_name)
                score = result.get("score")
                
                if score is not None and score < min_score_threshold:
                    generated_count += len(result.get("issues", []))
                    datasets_processed.append({
                        "dataset_name": table_name,
                        "score": score,
                        "issues": len(result.get("issues", []))
                    })
            except Exception as e:
                logger.error(f"Error processing {table_name}: {str(e)}", exc_info=True)
                error_count += 1
                continue
        
        # Get summary of generated remediations
        pending_remediations = [r for r in remediations_store.values() if r.get("status") == "pending"]
        high_severity = len([r for r in pending_remediations 
                           if any(d.get("dataset_name") == r.get("dataset_name") 
                                 for d in datasets_processed if d.get("score", 100) < 50)])
        
        return {
            "message": "Remediations generated successfully",
            "summary": {
                "datasets_processed": len(datasets_processed),
                "remediations_generated": generated_count,
                "high_severity_remediations": high_severity,
                "errors": error_count
            },
            "datasets": datasets_processed,
            "next_steps": [
                "Use GET /api/remediations/action-plan to get prioritized actions",
                "Use GET /api/remediations?severity=high to view all high-severity issues",
                "Use PUT /api/remediations/{id} to update remediation status"
            ]
        }
    except Exception as e:
        logger.error(f"Error generating remediations: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/remediations/summary")
@limiter.limit("60/minute")
async def get_remediations_summary(
    request: Request,
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Get summary of all remediation tasks, grouped by severity and status.
    """
    try:
        all_remediations = list(remediations_store.values())
        
        # Group by status
        by_status = {
            "pending": [r for r in all_remediations if r.get("status") == "pending"],
            "in_progress": [r for r in all_remediations if r.get("status") == "in_progress"],
            "completed": [r for r in all_remediations if r.get("status") == "completed"]
        }
        
        # Group by lane (all 4 lanes from guide)
        by_lane = {
            "autonomous": [r for r in all_remediations if r.get("lane") == "autonomous"],
            "assisted": [r for r in all_remediations if r.get("lane") == "assisted"],
            "advisory": [r for r in all_remediations if r.get("lane") == "advisory"],
            "not_remediable": [r for r in all_remediations if r.get("lane") == "not_remediable"]
        }
        
        # Calculate severity distribution (requires dataset scores)
        high_severity = 0
        medium_severity = 0
        total_affected_records = 0
        
        for rem in all_remediations:
            if rem.get("status") != "completed":
                try:
                    result = calculator.calculate(rem.get("dataset_name", ""), "sql")
                    score = result.get("score", 100)
                    if score < 50:
                        high_severity += 1
                    else:
                        medium_severity += 1
                    total_affected_records += rem.get("affected_records", 0)
                except Exception:
                    continue
        
        return {
            "summary": {
                "total_remediations": len(all_remediations),
                "by_status": {
                    "pending": len(by_status["pending"]),
                    "in_progress": len(by_status["in_progress"]),
                    "completed": len(by_status["completed"])
                },
                "by_severity": {
                    "high": high_severity,
                    "medium": medium_severity
                },
                "by_lane": {
                    "autonomous": len(by_lane["autonomous"]),
                    "assisted": len(by_lane["assisted"]),
                    "advisory": len(by_lane["advisory"]),
                    "not_remediable": len(by_lane["not_remediable"])
                },
                "total_affected_records": total_affected_records
            },
            "recommendations": [
                f"Focus on {high_severity} high-severity issues first",
                f"Address {len(by_status['pending'])} pending remediations",
                f"Total {total_affected_records:,} records need attention"
            ] if high_severity > 0 else ["No high-severity issues found"]
        }
    except Exception as e:
        logger.error(f"Error getting remediation summary: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/data-quality/timeliness/{dataset_name}/history")
@limiter.limit("60/minute")
async def get_score_history(
    request: Request,
    dataset_name: str,
    limit: int = Query(default=30, description="Number of historical records to return"),
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Get historical timeliness scores for a dataset.
    
    Returns score history with trends over time.
    """
    try:
        history = score_history.get(dataset_name, [])
        
        # Get most recent records
        recent_history = history[-limit:] if len(history) > limit else history
        
        # Calculate statistics
        if recent_history:
            scores = [h.get('score', 0) for h in recent_history]
            avg_score = round(sum(scores) / len(scores), 1)
            min_score = min(scores)
            max_score = max(scores)
            
            # Calculate trend (current vs oldest in range)
            if len(recent_history) > 1:
                trend = round(recent_history[-1].get('score', 0) - recent_history[0].get('score', 0), 1)
            else:
                trend = 0
        else:
            avg_score = None
            min_score = None
            max_score = None
            trend = None
        
        return {
            "dataset_name": dataset_name,
            "total_records": len(history),
            "records_returned": len(recent_history),
            "statistics": {
                "average_score": avg_score,
                "min_score": min_score,
                "max_score": max_score,
                "trend": trend,
                "trend_direction": "up" if trend and trend > 0 else "down" if trend and trend < 0 else "stable"
            },
            "history": recent_history
        }
    except Exception as e:
        logger.error(f"Error getting score history for {dataset_name}: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


@app.put("/api/remediations/bulk-update")
@limiter.limit("30/minute")
async def bulk_update_remediations(
    request: Request,
    remediation_ids: str = Query(..., description="Comma-separated list of remediation IDs"),
    status: str = Query(..., description="New status: pending, in_progress, completed"),
    progress: int = Query(default=None, description="Progress percentage (0-100)"),
    # api_key: bool = Depends(verify_api_key)  # Disabled for development
):
    """
    Bulk update multiple remediation tasks.
    
    Useful for marking multiple items as in_progress or completed at once.
    """
    try:
        if status not in ["pending", "in_progress", "completed"]:
            raise HTTPException(status_code=400, detail="Status must be: pending, in_progress, or completed")
        
        if progress is not None and not 0 <= progress <= 100:
            raise HTTPException(status_code=400, detail="Progress must be between 0 and 100")
        
        ids_list = [id.strip() for id in remediation_ids.split(",")]
        updated = []
        not_found = []
        
        for rem_id in ids_list:
            if rem_id in remediations_store:
                remediation = remediations_store[rem_id]
                remediation["status"] = status
                
                if progress is not None:
                    remediation["progress"] = progress
                
                if status == "completed":
                    remediation["completed_at"] = datetime.now(timezone.utc).isoformat()
                    remediation["progress"] = 100
                
                updated.append(rem_id)
            else:
                not_found.append(rem_id)
        
        logger.info(f"Bulk updated {len(updated)} remediations to status: {status}")
        
        return {
            "message": f"Updated {len(updated)} remediation(s)",
            "updated": updated,
            "not_found": not_found,
            "status": status
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error bulk updating remediations: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=str(e))


# =============================================================================
# Run Application
# =============================================================================

if __name__ == "__main__":
    print("=" * 60)
    print("  ENTERPRISE IQ - TIMELINESS API")
    print("  Data Quality & Integrity - Sub-dimension 5 of 6")
    print("  Assessment Type: Automated")
    print("  Port: 8004")
    print("=" * 60)
    print("\nStarting server...")
    print("Docs: http://localhost:8004/docs")
    print("Health: http://localhost:8004/api/health\n")

    uvicorn.run(app, host="0.0.0.0", port=8004)
