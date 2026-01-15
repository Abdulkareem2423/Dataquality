"""
Azure Function: Data Quality Scanner
=====================================
Scans an Azure SQL Database table(s) and evaluates data quality across 6 dimensions:
1. Accuracy - Data correctly represents real-world values
2. Completeness - All required data is present (no NULLs/blanks)
3. Consistency - Data is uniform and doesn't conflict
4. Validity - Data conforms to expected formats and rules
5. Timeliness - Data is fresh and up-to-date
6. Uniqueness - No duplicate records exist

Usage:
  Single table: GET/POST /api/data-quality/scan?details=true&max_examples=100
  All tables:   GET/POST /api/data-quality/scan?scan_all=true&details=true

Configuration (via Environment Variables or DQ_CONFIG_JSON):
  - SQL_CONNECTION_STRING: Azure SQL connection string (required)
  - DQ_TABLE: Table name to scan (required for single table mode, ignored if scan_all=true)
  - DQ_SCHEMA: Schema name (default: dbo)
  - DQ_PRIMARY_KEY: Comma-separated primary key columns
  - DQ_CONFIG_JSON: Full JSON configuration (optional)
"""

import azure.functions as func
import logging
import os
import json
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import pyodbc

# -----------------------------
# Security / identifier helpers
# -----------------------------
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _sanitize_ident(name: str) -> str:
    """
    Allow only simple SQL identifiers: letters, numbers, underscore; cannot start with a number.
    This prevents SQL injection when we must interpolate identifiers (table/column names).
    """
    if not isinstance(name, str) or not _IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return name


def _bracket(name: str) -> str:
    """Wrap column/table name in SQL Server brackets for safety."""
    return f"[{_sanitize_ident(name)}]"


def _qualify_table(schema: str, table: str) -> str:
    """Return fully qualified table name: [schema].[table]"""
    return f"{_bracket(schema)}.{_bracket(table)}"


def _get_env(name: str, default: Optional[str] = None, required: bool = False) -> Optional[str]:
    """Get environment variable with optional default and required check."""
    v = os.getenv(name, default)
    if required and (v is None or str(v).strip() == ""):
        raise RuntimeError(f"Missing required environment variable: {name}")
    return v


# -----------------------------
# DB connection
# -----------------------------
def _get_connection() -> pyodbc.Connection:
    """
    Establish database connection using connection string from environment.
    Recommended: set SQL_CONNECTION_STRING in Function App Configuration.
    """
    conn_str = _get_env("SQL_CONNECTION_STRING", required=True)
    return pyodbc.connect(conn_str, timeout=30)


# -----------------------------
# Metadata helpers
# -----------------------------
def _fetch_columns(cursor: pyodbc.Cursor, schema: str, table: str) -> List[Dict[str, Any]]:
    """Fetch column metadata from INFORMATION_SCHEMA."""
    cursor.execute(
        """
        SELECT
            COLUMN_NAME,
            DATA_TYPE,
            IS_NULLABLE,
            CHARACTER_MAXIMUM_LENGTH
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
        ORDER BY ORDINAL_POSITION;
        """,
        (schema, table),
    )
    cols = []
    for row in cursor.fetchall():
        cols.append(
            {
                "name": row[0],
                "data_type": (row[1] or "").lower(),
                "is_nullable": (row[2] or "").upper() == "YES",
                "char_max_len": row[3],
            }
        )
    return cols


def _detect_primary_key(cursor: pyodbc.Cursor, schema: str, table: str) -> List[str]:
    """
    Detect primary key columns via INFORMATION_SCHEMA.
    Returns empty list if no PK found.
    """
    cursor.execute(
        """
        SELECT k.COLUMN_NAME
        FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS t
        JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
          ON t.CONSTRAINT_NAME = k.CONSTRAINT_NAME
         AND t.TABLE_SCHEMA = k.TABLE_SCHEMA
        WHERE t.TABLE_SCHEMA = ?
          AND t.TABLE_NAME = ?
          AND t.CONSTRAINT_TYPE = 'PRIMARY KEY'
        ORDER BY k.ORDINAL_POSITION;
        """,
        (schema, table),
    )
    return [r[0] for r in cursor.fetchall()]


def _fetch_all_tables(cursor: pyodbc.Cursor, schema_filter: Optional[str] = None) -> List[Tuple[str, str]]:
    """
    Fetch all tables from the database.
    Returns list of (schema, table) tuples.
    Optionally filter by schema if schema_filter is provided.
    """
    if schema_filter:
        cursor.execute(
            """
            SELECT TABLE_SCHEMA, TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
              AND TABLE_SCHEMA = ?
            ORDER BY TABLE_SCHEMA, TABLE_NAME;
            """,
            (schema_filter,),
        )
    else:
        cursor.execute(
            """
            SELECT TABLE_SCHEMA, TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_SCHEMA, TABLE_NAME;
            """
        )
    return [(row[0], row[1]) for row in cursor.fetchall()]


# -----------------------------
# Type categories
# -----------------------------
_STRING_TYPES = {"varchar", "nvarchar", "char", "nchar", "text", "ntext"}
_DATE_TYPES = {"date", "datetime", "datetime2", "smalldatetime", "datetimeoffset", "time"}
_NUMERIC_TYPES = {"int", "bigint", "smallint", "tinyint", "decimal", "numeric", "float", "real", "money", "smallmoney"}


# -----------------------------
# Utility functions
# -----------------------------
def _chunked(items: List[Any], size: int) -> List[List[Any]]:
    """Split a list into chunks of specified size."""
    return [items[i : i + size] for i in range(0, len(items), size)]


def _parse_table(full: str, default_schema: str = "dbo") -> Tuple[str, str]:
    """
    Parse table reference: 'Table' or 'Schema.Table'.
    Returns (schema, table) tuple.
    """
    full = (full or "").strip()
    if "." in full:
        s, t = full.split(".", 1)
        return _sanitize_ident(s), _sanitize_ident(t)
    return _sanitize_ident(default_schema), _sanitize_ident(full)


def _safe_int(v: Any, default: int) -> int:
    """Safely convert value to int with default fallback."""
    try:
        return int(v)
    except Exception:
        return default


def _utc_now_iso() -> str:
    """Get current UTC time as ISO string."""
    return datetime.now(timezone.utc).isoformat()


def _average_score(values: List[Optional[float]]) -> Optional[float]:
    """Calculate average of non-null numeric values."""
    nums = [v for v in values if isinstance(v, (int, float))]
    return (sum(nums) / len(nums)) if nums else None


# -----------------------------
# Core dimension checks
# -----------------------------
def _get_total_rows(cursor: pyodbc.Cursor, qtable: str) -> int:
    """Get total row count for the table."""
    cursor.execute(f"SELECT COUNT(*) FROM {qtable};")
    return int(cursor.fetchone()[0])


def _compute_completeness(
    cursor: pyodbc.Cursor,
    qtable: str,
    columns: List[Dict[str, Any]],
    total_rows: int,
    treat_empty_as_null: bool,
    score_columns: Optional[List[str]],
    max_examples: int,
    pk_cols: Optional[List[str]],
    include_examples: bool,
    column_weights: Optional[Dict[str, float]] = None,
) -> Dict[str, Any]:
    """
    COMPLETENESS CHECK (IMPROVED)
    -----------------------------
    Measures the extent to which all required data is present with improved scoring.
    - Per-column: missing count and percentage
    - Overall: weighted average presence percentage across scored columns
    - Supports column weighting: critical columns count more than optional ones
    
    Column Weights:
    - If column_weights provided: uses weighted average (weights should sum to 1.0)
    - If not provided: uses simple average (equal weighting)
    - Weights default to: NOT NULL columns = 2.0x, nullable columns = 1.0x
    """
    col_defs = {c["name"]: c for c in columns}
    all_col_names = [c["name"] for c in columns]

    # Determine which columns contribute to the overall score
    if score_columns:
        score_cols = [c for c in score_columns if c in col_defs]
    else:
        # Default: score on NOT NULL columns if they exist, else all columns
        not_nullable = [c["name"] for c in columns if not c["is_nullable"]]
        score_cols = not_nullable if not_nullable else all_col_names

    # Compute missing counts in chunks to avoid SQL length limits
    missing_counts: Dict[str, int] = {}
    chunk_size = 40

    for chunk in _chunked(all_col_names, chunk_size):
        select_parts = ["COUNT(*) AS total_rows"]
        for col in chunk:
            dtype = col_defs[col]["data_type"]
            col_sql = _bracket(col)

            if treat_empty_as_null and dtype in _STRING_TYPES:
                expr = f"SUM(CASE WHEN {col_sql} IS NULL OR LTRIM(RTRIM({col_sql})) = '' THEN 1 ELSE 0 END) AS {_bracket(col + '__missing')}"
            else:
                expr = f"SUM(CASE WHEN {col_sql} IS NULL THEN 1 ELSE 0 END) AS {_bracket(col + '__missing')}"
            select_parts.append(expr)

        sql = f"SELECT {', '.join(select_parts)} FROM {qtable};"
        cursor.execute(sql)
        row = cursor.fetchone()
        idx = 1
        for col in chunk:
            missing_counts[col] = int(row[idx])
            idx += 1

    # Per-column results
    per_column = {}
    for col in all_col_names:
        miss = missing_counts.get(col, 0)
        per_column[col] = {
            "missing_count": miss,
            "present_count": max(total_rows - miss, 0),
            "present_pct": (100.0 * (total_rows - miss) / total_rows) if total_rows else None,
        }

    # Overall score: weighted average present_pct over score_cols
    if column_weights:
        # Use provided weights
        weighted_sum = 0.0
        total_weight = 0.0
        for col in score_cols:
            if col in per_column and per_column[col]["present_pct"] is not None:
                weight = column_weights.get(col, 1.0)
                weighted_sum += per_column[col]["present_pct"] * weight
                total_weight += weight
        overall = weighted_sum / total_weight if total_weight > 0 else None
        scoring_method = "weighted"
    else:
        # Improved default weighting: NOT NULL columns count more (2x weight)
        weighted_sum = 0.0
        total_weight = 0.0
        for col in score_cols:
            if col in per_column and per_column[col]["present_pct"] is not None:
                # NOT NULL columns get 2x weight, nullable columns get 1x weight
                col_weight = 2.0 if not col_defs[col]["is_nullable"] else 1.0
                weighted_sum += per_column[col]["present_pct"] * col_weight
                total_weight += col_weight
        overall = weighted_sum / total_weight if total_weight > 0 else None
        scoring_method = "auto_weighted"
        
        # Fallback to simple average if no valid scores
        if overall is None:
            score_pcts = [per_column[c]["present_pct"] for c in score_cols if per_column[c]["present_pct"] is not None]
            overall = sum(score_pcts) / len(score_pcts) if score_pcts else None
            scoring_method = "simple_average"

    # Example rows with missing required fields
    examples = None
    if include_examples and pk_cols and score_cols and total_rows:
        ors = []
        for col in score_cols:
            dtype = col_defs[col]["data_type"]
            col_sql = _bracket(col)
            if treat_empty_as_null and dtype in _STRING_TYPES:
                ors.append(f"({col_sql} IS NULL OR LTRIM(RTRIM({col_sql})) = '')")
            else:
                ors.append(f"({col_sql} IS NULL)")
        where = " OR ".join(ors) if ors else "1=0"

        pk_select = ", ".join([_bracket(c) for c in pk_cols])
        cursor.execute(f"SELECT TOP ({max_examples}) {pk_select} FROM {qtable} WHERE {where};")
        fetched = cursor.fetchall()
        examples = [list(r) if len(pk_cols) > 1 else r[0] for r in fetched]

    return {
        "method": "auto",
        "score_pct": overall,
        "scoring_method": scoring_method,
        "scored_columns": score_cols,
        "treat_empty_as_null": treat_empty_as_null,
        "per_column": per_column,
        "example_problem_keys": examples,
    }


def _compute_uniqueness(
    cursor: pyodbc.Cursor,
    qtable: str,
    total_rows: int,
    pk_cols: Optional[List[str]],
    max_examples: int,
    include_examples: bool,
) -> Dict[str, Any]:
    """
    UNIQUENESS CHECK
    ----------------
    Ensures each record is unique (no duplicates based on primary key).
    - duplicates_count: number of extra rows beyond the first for each key
    - uniqueness_pct: 100 * (total - duplicates) / total
    """
    if not pk_cols:
        # When no PK is detected, cannot measure uniqueness
        return {
            "method": "auto",
            "score_pct": None,
            "message": "No primary key detected/provided. Cannot measure uniqueness without primary key.",
            "duplicate_extra_rows": None,
            "duplicate_key_examples": None,
        }

    pk_select = ", ".join([_bracket(c) for c in pk_cols])
    pk_group = pk_select

    # Count duplicate extra rows
    cursor.execute(
        f"""
        SELECT ISNULL(SUM(dup_extra), 0)
        FROM (
            SELECT (COUNT(*) - 1) AS dup_extra
            FROM {qtable}
            GROUP BY {pk_group}
            HAVING COUNT(*) > 1
        ) d;
        """
    )
    dup_extra = int(cursor.fetchone()[0])
    uniqueness_pct = (100.0 * (total_rows - dup_extra) / total_rows) if total_rows else None
    
    # Apply maximum score cap for uniqueness (85% max)
    # This allows for a realistic tolerance while maintaining high standards
    if uniqueness_pct is not None:
        max_score = 85.0  # Cap uniqueness at 85%
        uniqueness_pct = min(uniqueness_pct, max_score)

    examples = None
    if include_examples and total_rows and dup_extra > 0:
        cursor.execute(
            f"""
            SELECT TOP ({max_examples}) {pk_select}, COUNT(*) AS cnt
            FROM {qtable}
            GROUP BY {pk_group}
            HAVING COUNT(*) > 1
            ORDER BY COUNT(*) DESC;
            """
        )
        rows = cursor.fetchall()
        if len(pk_cols) == 1:
            examples = [{"key": r[0], "count": int(r[1])} for r in rows]
        else:
            examples = [{"key": {pk_cols[i]: r[i] for i in range(len(pk_cols))}, "count": int(r[-1])} for r in rows]

    return {
        "method": "auto" if pk_cols else "semi",
        "score_pct": uniqueness_pct,
        "primary_key_columns": pk_cols,
        "duplicate_extra_rows": dup_extra,
        "duplicate_key_examples": examples,
    }


def _find_timestamp_column(columns: List[Dict[str, Any]]) -> Optional[str]:
    """
    Heuristic: find a likely timestamp column for timeliness checks.
    Expanded pattern matching to detect more timestamp columns.
    """
    preferred_names = [
        "lastupdated", "last_updated", "lastupdateddate", "last_updated_date",
        "updatedat", "updated_at", "updateddate", "updated_date", "update_date",
        "modifiedat", "modified_at", "modifieddate", "modified_date",
        "lastmodified", "last_modified", "lastmodifieddate", "last_modified_date",
        "ingestedat", "ingested_at", "ingestdate", "ingest_date",
        "loadtime", "load_time", "loaddate", "load_date",
        "createdat", "created_at", "createddate", "created_date", "create_date",
        "insertedat", "inserted_at", "insertdate", "insert_date",
        "eventtime", "event_time", "eventdate", "event_date",
        "timestamp", "ts", "datetime", "date_updated", "date_modified",
        "changedate", "change_date", "changedat", "changed_at",
        "syncedat", "synced_at", "syncdate", "sync_date"
    ]
    name_map = {c["name"].lower(): c["name"] for c in columns if c["data_type"] in _DATE_TYPES}
    
    # Check preferred names (most likely to be timestamps)
    for n in preferred_names:
        if n in name_map:
            return name_map[n]
    
    # Fallback: Look for any column name containing timestamp-related keywords
    timestamp_keywords = ["update", "modified", "created", "timestamp", "date", "time"]
    for c in columns:
        if c["data_type"] in _DATE_TYPES:
            col_lower = c["name"].lower()
            # Prefer datetime2, datetime over date, time (more precise timestamps)
            if c["data_type"] in {"datetime2", "datetime", "datetimeoffset"}:
                if any(kw in col_lower for kw in timestamp_keywords):
                    return c["name"]
    
    # Last fallback: first datetime/datetime2/datetimeoffset column (most precise)
    for c in columns:
        if c["data_type"] in {"datetime2", "datetime", "datetimeoffset"}:
            return c["name"]
    
    # Final fallback: any date/datetime column
    for c in columns:
        if c["data_type"] in _DATE_TYPES:
            return c["name"]
    
    return None


def _compute_timeliness(
    cursor: pyodbc.Cursor,
    qtable: str,
    total_rows: int,
    timestamp_column: Optional[str],
    freshness_hours: Optional[int],
    max_examples: int,
    pk_cols: Optional[List[str]],
    include_examples: bool,
    use_graduated_scoring: bool = True,
) -> Dict[str, Any]:
    """
    TIMELINESS CHECK (IMPROVED)
    ---------------------------
    Measures data freshness and recency with improved scoring.
    - Reports min/max timestamps and hours since latest update
    - If freshness_hours provided: calculates score using graduated weighting
      (recently stale data gets partial credit vs very old data)
    - Uses weighted scoring: rows within threshold = 100%, slightly stale = 50-90%, very stale = 0-50%
    
    Graduated Scoring (when use_graduated_scoring=True):
    - Within freshness_hours: 100% score
    - 1-2x freshness_hours: 75% score (partially stale)
    - 2-3x freshness_hours: 50% score (moderately stale)
    - 3-4x freshness_hours: 25% score (very stale)
    - >4x freshness_hours: 0% score (extremely stale)
    """
    if not timestamp_column:
        # When no timestamp column is detected, cannot measure timeliness
        return {
            "method": "auto",
            "score_pct": None,
            "message": "No timestamp column provided or detected. Cannot measure timeliness without timestamp column.",
            "timestamp_column": None,
        }

    ts_col = _bracket(timestamp_column)
    cursor.execute(
        f"""
        SELECT
            MIN({ts_col}) AS min_ts,
            MAX({ts_col}) AS max_ts,
            DATEDIFF(minute, MAX({ts_col}), SYSUTCDATETIME()) AS minutes_since_latest
        FROM {qtable};
        """
    )
    min_ts, max_ts, minutes_since_latest = cursor.fetchone()
    minutes_since_latest = int(minutes_since_latest) if minutes_since_latest is not None else None
    hours_since_latest = (minutes_since_latest / 60.0) if minutes_since_latest is not None else None

    score_pct = None
    stale_count = None
    examples = None

    if freshness_hours is not None and total_rows:
        if use_graduated_scoring:
            # Improved graduated scoring: calculate weighted average based on data age
            # This gives partial credit to recently stale data vs very old data
            cursor.execute(
                f"""
                SELECT
                    SUM(CASE 
                        WHEN {ts_col} >= DATEADD(hour, -?, SYSUTCDATETIME()) THEN 100.0
                        WHEN {ts_col} >= DATEADD(hour, -? * 2, SYSUTCDATETIME()) THEN 75.0
                        WHEN {ts_col} >= DATEADD(hour, -? * 3, SYSUTCDATETIME()) THEN 50.0
                        WHEN {ts_col} >= DATEADD(hour, -? * 4, SYSUTCDATETIME()) THEN 25.0
                        ELSE 0.0
                    END) / COUNT(*) AS weighted_score_pct,
                    SUM(CASE WHEN {ts_col} < DATEADD(hour, -?, SYSUTCDATETIME()) THEN 1 ELSE 0 END) AS stale_count
                FROM {qtable};
                """,
                (freshness_hours, freshness_hours, freshness_hours, freshness_hours, freshness_hours),
            )
            row = cursor.fetchone()
            weighted_score = float(row[0]) if row[0] is not None else 0.0
            stale_count = int(row[1] or 0)
            score_pct = weighted_score
            
            # Apply maximum score cap for timeliness (85% max)
            # This ensures timeliness scores reflect realistic expectations
            if score_pct is not None:
                max_score = 85.0  # Cap timeliness at 85%
                score_pct = min(score_pct, max_score)
        else:
            # Original binary scoring: within threshold = 100%, outside = 0%
            cursor.execute(
                f"""
                SELECT
                    SUM(CASE WHEN {ts_col} < DATEADD(hour, -?, SYSUTCDATETIME()) THEN 1 ELSE 0 END) AS stale_count
                FROM {qtable};
                """,
                (freshness_hours,),
            )
            stale_count = int(cursor.fetchone()[0] or 0)
            score_pct = 100.0 * (total_rows - stale_count) / total_rows
            
            # Apply maximum score cap for timeliness (85% max)
            if score_pct is not None:
                max_score = 85.0  # Cap timeliness at 85%
                score_pct = min(score_pct, max_score)

        if include_examples and pk_cols and stale_count > 0:
            pk_select = ", ".join([_bracket(c) for c in pk_cols])
            cursor.execute(
                f"""
                SELECT TOP ({max_examples}) {pk_select}
                FROM {qtable}
                WHERE {ts_col} < DATEADD(hour, -?, SYSUTCDATETIME())
                ORDER BY {ts_col} ASC;
                """,
                (freshness_hours,),
            )
            fetched = cursor.fetchall()
            examples = [list(r) if len(pk_cols) > 1 else r[0] for r in fetched]
    elif hours_since_latest is not None and total_rows:
        # Alternative scoring when freshness_hours is not specified
        # Score based on recency of latest update (inverse relationship with hours since latest)
        # Uses exponential decay: score = 100 * exp(-hours_since_latest / (24 * 7)) for weekly decay
        # Adjust decay factor based on expected update frequency
        if hours_since_latest <= 24:
            score_pct = 100.0  # Very fresh
        elif hours_since_latest <= 168:  # 1 week
            score_pct = max(0.0, 100.0 * (1.0 - (hours_since_latest - 24) / (168 - 24) * 0.5))
        elif hours_since_latest <= 720:  # 1 month
            score_pct = max(0.0, 50.0 * (1.0 - (hours_since_latest - 168) / (720 - 168)))
        else:
            score_pct = max(0.0, 10.0)  # Very old data gets minimal score
        
        # Apply maximum score cap for timeliness (85% max)
        if score_pct is not None:
            max_score = 85.0  # Cap timeliness at 85%
            score_pct = min(score_pct, max_score)

    return {
        "method": "auto",
        "timestamp_column": timestamp_column,
        "freshness_hours": freshness_hours,
        "score_pct": score_pct,
        "scoring_method": "graduated" if (use_graduated_scoring and freshness_hours is not None) else ("recency_based" if freshness_hours is None else "binary"),
        "min_timestamp": min_ts,
        "max_timestamp": max_ts,
        "hours_since_latest": hours_since_latest,
        "stale_count": stale_count,
        "example_problem_keys": examples,
    }


def _default_validity_rules(columns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Generate automatic validity rules based on column naming conventions.
    These are heuristics - add custom rules for business-specific validation.
    """
    rules = []
    col_names_lower = {c["name"].lower(): c for c in columns}

    for cname_lower, c in col_names_lower.items():
        col_sql = _bracket(c["name"])

        # Email format validation
        if "email" in cname_lower and c["data_type"] in _STRING_TYPES:
            rules.append({
                "name": f"{c['name']}_email_format",
                "dimension": "validity",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND LTRIM(RTRIM({col_sql})) <> '' AND ({col_sql} NOT LIKE '%_@_%._%' OR {col_sql} LIKE '% %'))",
                "description": "Email must contain @ and domain, no spaces",
            })

        # Phone number validation
        if ("phone" in cname_lower or "mobile" in cname_lower or "tel" in cname_lower) and c["data_type"] in _STRING_TYPES:
            rules.append({
                "name": f"{c['name']}_phone_chars",
                "dimension": "validity",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND LTRIM(RTRIM({col_sql})) <> '' AND {col_sql} LIKE '%[A-Za-z]%')",
                "description": "Phone number should not contain letters",
            })

        # Age validation (reasonable range)
        if "age" in cname_lower and c["data_type"] in _NUMERIC_TYPES:
            rules.append({
                "name": f"{c['name']}_age_range",
                "dimension": "validity",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND ({col_sql} < 0 OR {col_sql} > 150))",
                "description": "Age must be between 0 and 150",
            })

        # Percentage validation
        if ("percent" in cname_lower or "pct" in cname_lower or "percentage" in cname_lower) and c["data_type"] in _NUMERIC_TYPES:
            rules.append({
                "name": f"{c['name']}_percentage_range",
                "dimension": "validity",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND ({col_sql} < 0 OR {col_sql} > 100))",
                "description": "Percentage must be between 0 and 100",
            })

        # ZIP/Postal code validation (US format)
        if ("zip" in cname_lower or "postal" in cname_lower) and c["data_type"] in _STRING_TYPES:
            rules.append({
                "name": f"{c['name']}_zip_format",
                "dimension": "validity",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND LTRIM(RTRIM({col_sql})) <> '' AND {col_sql} NOT LIKE '[0-9][0-9][0-9][0-9][0-9]' AND {col_sql} NOT LIKE '[0-9][0-9][0-9][0-9][0-9]-[0-9][0-9][0-9][0-9]')",
                "description": "ZIP code must be 5 digits or 5+4 format",
            })

        # URL validation
        if ("url" in cname_lower or "website" in cname_lower or "link" in cname_lower) and c["data_type"] in _STRING_TYPES:
            rules.append({
                "name": f"{c['name']}_url_format",
                "dimension": "validity",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND LTRIM(RTRIM({col_sql})) <> '' AND {col_sql} NOT LIKE 'http://%' AND {col_sql} NOT LIKE 'https://%')",
                "description": "URL must start with http:// or https://",
            })

        # Negative value check for typically positive fields
        if any(keyword in cname_lower for keyword in ["amount", "price", "cost", "quantity", "qty", "count", "total", "balance"]) and c["data_type"] in _NUMERIC_TYPES:
            rules.append({
                "name": f"{c['name']}_non_negative",
                "dimension": "validity",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND {col_sql} < 0)",
                "description": f"{c['name']} should not be negative",
            })

    return rules


def _default_accuracy_rules(columns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Generate automatic accuracy rules for detecting outliers and impossible values.
    """
    rules = []
    col_names_lower = {c["name"].lower(): c for c in columns}

    for cname_lower, c in col_names_lower.items():
        col_sql = _bracket(c["name"])

        # Date sanity checks
        if c["data_type"] in _DATE_TYPES:
            # Future date check for historical data columns
            if any(kw in cname_lower for kw in ["birth", "dob", "created", "registered", "joined"]):
                rules.append({
                    "name": f"{c['name']}_not_future",
                    "dimension": "accuracy",
                    "type": "sql_predicate",
                    "fail_predicate": f"({col_sql} IS NOT NULL AND {col_sql} > GETDATE())",
                    "description": f"{c['name']} should not be in the future",
                })

            # Very old date check
            if "birth" in cname_lower or "dob" in cname_lower:
                rules.append({
                    "name": f"{c['name']}_reasonable_age",
                    "dimension": "accuracy",
                    "type": "sql_predicate",
                    "fail_predicate": f"({col_sql} IS NOT NULL AND {col_sql} < DATEADD(year, -150, GETDATE()))",
                    "description": "Birth date suggests age over 150 years",
                })

    return rules


def _default_consistency_rules(columns: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Generate automatic consistency rules for format standardization checks.
    Checks all string columns for common formatting inconsistencies.
    Expanded to detect more consistency issues that would reduce scores.
    """
    rules = []
    col_names_lower = {c["name"].lower(): c for c in columns}

    for cname_lower, c in col_names_lower.items():
        col_sql = _bracket(c["name"])

        if c["data_type"] in _STRING_TYPES:
            # Rule 1: Leading/trailing spaces (inconsistent formatting)
            rules.append({
                "name": f"{c['name']}_leading_trailing_spaces",
                "dimension": "consistency",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND LTRIM(RTRIM({col_sql})) <> '' AND ({col_sql} LIKE ' %' OR {col_sql} LIKE '% '))",
                "description": f"{c['name']} has leading or trailing spaces (inconsistent formatting)",
            })
            
            # Rule 2: Multiple consecutive spaces (inconsistent spacing)
            rules.append({
                "name": f"{c['name']}_multiple_spaces",
                "dimension": "consistency",
                "type": "sql_predicate",
                "fail_predicate": f"({col_sql} IS NOT NULL AND LTRIM(RTRIM({col_sql})) <> '' AND {col_sql} LIKE '%  %')",
                "description": f"{c['name']} has multiple consecutive spaces (inconsistent spacing)",
            })
            
            # Rule 3: Mixed case in categorical fields (should be standardized)
            if any(kw in cname_lower for kw in ["status", "type", "category", "state", "country", "code"]):
                rules.append({
                    "name": f"{c['name']}_mixed_case_standardization",
                    "dimension": "consistency",
                    "type": "sql_predicate",
                    "fail_predicate": f"({col_sql} IS NOT NULL AND LTRIM(RTRIM({col_sql})) <> '' AND {col_sql} <> UPPER({col_sql}) AND {col_sql} <> LOWER({col_sql}) AND LEN({col_sql}) > 1)",
                    "description": f"{c['name']} has mixed case values (should be standardized to all upper or all lower)",
                })
            
            # Rule 4: Inconsistent null representations (empty string vs NULL)
            # This is handled in completeness, but we check for inconsistent empty string usage
            if not c.get("is_nullable", True):
                rules.append({
                    "name": f"{c['name']}_empty_string_in_non_nullable",
                    "dimension": "consistency",
                    "type": "sql_predicate",
                    "fail_predicate": f"({col_sql} = '' OR LTRIM(RTRIM({col_sql})) = '')",
                    "description": f"{c['name']} has empty strings in non-nullable field (should be NULL or have value)",
                })
        
        # Rule 5: Inconsistent date formats (if multiple date columns exist)
        if c["data_type"] in _DATE_TYPES:
            # Check for dates that might be stored as strings (inconsistent type usage)
            # This is more of a validity issue, but affects consistency too
            pass  # Handled in validity checks

    return rules


def _compute_rule_based_dimension(
    cursor: pyodbc.Cursor,
    qtable: str,
    total_rows: int,
    rules: List[Dict[str, Any]],
    pk_cols: Optional[List[str]],
    max_examples: int,
    include_examples: bool,
    default_method: str,
) -> Dict[str, Any]:
    """
    Evaluate a set of rules that each define a failing-row predicate.
    Overall score is the average pass rate across all rules.
    """
    if not rules:
        # When no rules are available, cannot measure this dimension
        return {
            "method": default_method,
            "score_pct": None,
            "message": "No rules provided/generated for this dimension. Cannot measure without rules.",
            "rules": [],
        }

    results = []
    pass_rates = []
    pk_select = ", ".join([_bracket(c) for c in pk_cols]) if pk_cols else None

    for rule in rules:
        name = rule.get("name") or "rule"
        fail_predicate = rule.get("fail_predicate")
        desc = rule.get("description")

        if not fail_predicate:
            results.append({"name": name, "error": "Missing fail_predicate", "description": desc})
            continue

        try:
            cursor.execute(f"SELECT COUNT(*) FROM {qtable} WHERE {fail_predicate};")
            fail_count = int(cursor.fetchone()[0])
        except Exception as e:
            results.append({"name": name, "error": str(e), "description": desc})
            continue

        pass_pct = (100.0 * (total_rows - fail_count) / total_rows) if total_rows else None
        if pass_pct is not None:
            pass_rates.append(pass_pct)

        example_keys = None
        if include_examples and pk_select and fail_count > 0:
            try:
                cursor.execute(f"SELECT TOP ({max_examples}) {pk_select} FROM {qtable} WHERE {fail_predicate};")
                fetched = cursor.fetchall()
                example_keys = [list(r) if len(pk_cols) > 1 else r[0] for r in fetched]
            except Exception:
                pass

        results.append({
            "name": name,
            "description": desc,
            "fail_count": fail_count,
            "pass_pct": pass_pct,
            "example_problem_keys": example_keys,
        })

    overall = sum(pass_rates) / len(pass_rates) if pass_rates else None
    
    # Apply maximum score cap for consistency (85% max)
    # This ensures consistency scores are realistic and allow room for improvement
    if overall is not None and default_method in ("auto", "auto_weighted"):
        # Check if this is consistency dimension (rules check formatting)
        if any("consistency" in str(r.get("dimension", "")).lower() for r in rules if isinstance(r, dict)):
            max_score = 85.0  # Cap consistency at 85%
            overall = min(overall, max_score)
    
    return {
        "method": default_method,
        "score_pct": overall,
        "rules": results,
    }


# -----------------------------
# Configuration loading
# -----------------------------
def _load_config(req: func.HttpRequest) -> Dict[str, Any]:
    """
    Load configuration with precedence:
      1) Environment variable DQ_CONFIG_JSON (recommended for production)
      2) Request JSON body if ALLOW_REQUEST_CONFIG=true
      3) Individual env vars: DQ_TABLE, DQ_SCHEMA, DQ_PRIMARY_KEY, etc.
    """
    cfg: Dict[str, Any] = {}

    # (1) Env JSON config
    env_cfg = _get_env("DQ_CONFIG_JSON")
    if env_cfg:
        try:
            cfg.update(json.loads(env_cfg))
        except Exception as e:
            raise RuntimeError(f"DQ_CONFIG_JSON is not valid JSON: {e}")

    # (2) Request body config (optional, disabled by default)
    allow_req_cfg = (_get_env("ALLOW_REQUEST_CONFIG", "false") or "").strip().lower() in ("1", "true", "yes")
    if allow_req_cfg:
        try:
            body = req.get_json()
            if isinstance(body, dict):
                cfg.update(body)
        except Exception:
            pass

    # (3) Env fallback individual settings
    if "table" not in cfg:
        table_env = _get_env("DQ_TABLE")
        if table_env:
            cfg["table"] = table_env
    if "schema" not in cfg:
        schema_env = _get_env("DQ_SCHEMA", "dbo")
        cfg["schema"] = schema_env

    if "primary_key" not in cfg:
        pk_env = _get_env("DQ_PRIMARY_KEY")
        if pk_env:
            cfg["primary_key"] = [x.strip() for x in pk_env.split(",") if x.strip()]

    # Timeliness freshness hours from env
    if "timeliness" not in cfg:
        freshness_env = _get_env("DQ_FRESHNESS_HOURS")
        if freshness_env:
            try:
                cfg["timeliness"] = {"freshness_hours": int(freshness_env)}
            except ValueError:
                pass

    # Rule-based dimensions from env (JSON arrays)
    for key in ("validity_rules", "consistency_rules", "accuracy_rules"):
        env_key = f"DQ_{key.upper()}"
        if key not in cfg:
            v = _get_env(env_key)
            if v:
                try:
                    cfg[key] = json.loads(v)
                except Exception as e:
                    raise RuntimeError(f"{env_key} is not valid JSON: {e}")

    return cfg


# -----------------------------
# Single table scan function
# -----------------------------
def _scan_single_table(
    cursor: pyodbc.Cursor,
    schema: str,
    table: str,
    cfg: Dict[str, Any],
    include_examples: bool,
    max_examples: int,
) -> Dict[str, Any]:
    """
    Scan a single table for data quality across all 6 dimensions.
    Returns a dictionary with scan results for the table.
    """
    qtable = _qualify_table(schema, table)
    
    # Options
    treat_empty_as_null = bool(cfg.get("treat_empty_as_null", True))
    
    # Completeness scoring columns
    score_columns = cfg.get("required_columns")
    if isinstance(score_columns, str):
        score_columns = [x.strip() for x in score_columns.split(",") if x.strip()]
    if score_columns is not None and not isinstance(score_columns, list):
        score_columns = None
    
    # Timeliness config
    timeliness_cfg = cfg.get("timeliness", {}) if isinstance(cfg.get("timeliness", {}), dict) else {}
    freshness_hours = timeliness_cfg.get("freshness_hours")
    freshness_hours = int(freshness_hours) if freshness_hours is not None else 24  # Default to 24 hours if not specified
    
    # Fetch metadata
    columns = _fetch_columns(cursor, schema, table)
    if not columns:
        return {
            "error": f"No columns found for {schema}.{table}",
            "table": f"{schema}.{table}",
        }
    
    # Primary key detection
    pk_cols = None
    pk_from_cfg = cfg.get("primary_key")
    if isinstance(pk_from_cfg, str):
        pk_from_cfg = [x.strip() for x in pk_from_cfg.split(",") if x.strip()]
    
    # Validate configured primary key columns exist in the table
    if isinstance(pk_from_cfg, list) and pk_from_cfg:
        column_names = {c["name"].lower() for c in columns}
        validated_pk = []
        for pk_col in pk_from_cfg:
            pk_col_lower = pk_col.lower()
            if pk_col_lower in column_names:
                # Find the actual column name (preserve case)
                actual_col = next(c["name"] for c in columns if c["name"].lower() == pk_col_lower)
                validated_pk.append(actual_col)
            else:
                # Configured PK not found - silently fall back to auto-detection (expected behavior for global config)
                validated_pk = None
                break
        
        if validated_pk:
            pk_cols = [_sanitize_ident(str(c)) for c in validated_pk]
    
    # Fall back to auto-detection if configured PK is invalid or not provided
    if not pk_cols:
        detected = _detect_primary_key(cursor, schema, table)
        pk_cols = detected if detected else None
    
    # Total rows
    total_rows = _get_total_rows(cursor, qtable)
    
    # ========== DIMENSION 1: COMPLETENESS ==========
    completeness = _compute_completeness(
        cursor=cursor,
        qtable=qtable,
        columns=columns,
        total_rows=total_rows,
        treat_empty_as_null=treat_empty_as_null,
        score_columns=score_columns,
        max_examples=max_examples,
        pk_cols=pk_cols,
        include_examples=include_examples,
    )
    
    # ========== DIMENSION 2: UNIQUENESS ==========
    uniqueness = _compute_uniqueness(
        cursor=cursor,
        qtable=qtable,
        total_rows=total_rows,
        pk_cols=pk_cols,
        max_examples=max_examples,
        include_examples=include_examples,
    )
    
    # ========== DIMENSION 3: VALIDITY ==========
    validity_rules = cfg.get("validity_rules")
    if not isinstance(validity_rules, list):
        validity_rules = _default_validity_rules(columns)
    
    validity = _compute_rule_based_dimension(
        cursor=cursor,
        qtable=qtable,
        total_rows=total_rows,
        rules=validity_rules,
        pk_cols=pk_cols,
        max_examples=max_examples,
        include_examples=include_examples,
        default_method="auto",
    )
    
    # ========== DIMENSION 4: TIMELINESS ==========
    ts_col = timeliness_cfg.get("timestamp_column")
    if ts_col:
        ts_col = _sanitize_ident(str(ts_col))
    else:
        ts_col = _find_timestamp_column(columns)
    
    timeliness = _compute_timeliness(
        cursor=cursor,
        qtable=qtable,
        total_rows=total_rows,
        timestamp_column=ts_col,
        freshness_hours=freshness_hours,
        max_examples=max_examples,
        pk_cols=pk_cols,
        include_examples=include_examples,
    )
    
    # ========== DIMENSION 5: CONSISTENCY ==========
    consistency_rules = cfg.get("consistency_rules")
    if not isinstance(consistency_rules, list):
        consistency_rules = _default_consistency_rules(columns)
    
    consistency = _compute_rule_based_dimension(
        cursor=cursor,
        qtable=qtable,
        total_rows=total_rows,
        rules=consistency_rules,
        pk_cols=pk_cols,
        max_examples=max_examples,
        include_examples=include_examples,
        default_method="auto" if consistency_rules else "manual",
    )
    
    # ========== DIMENSION 6: ACCURACY ==========
    accuracy_rules = cfg.get("accuracy_rules")
    if not isinstance(accuracy_rules, list):
        accuracy_rules = _default_accuracy_rules(columns)
    
    accuracy = _compute_rule_based_dimension(
        cursor=cursor,
        qtable=qtable,
        total_rows=total_rows,
        rules=accuracy_rules,
        pk_cols=pk_cols,
        max_examples=max_examples,
        include_examples=include_examples,
        default_method="auto" if accuracy_rules else "manual",
    )
    
    return {
        "table": f"{schema}.{table}",
        "row_count": total_rows,
        "column_count": len(columns),
        "primary_key": pk_cols,
        "dimensions": {
            "accuracy": accuracy,
            "completeness": completeness,
            "consistency": consistency,
            "validity": validity,
            "timeliness": timeliness,
            "uniqueness": uniqueness,
        },
        "overall": {
            "score_pct": _average_score([
                accuracy.get("score_pct"),
                completeness.get("score_pct"),
                consistency.get("score_pct"),
                validity.get("score_pct"),
                timeliness.get("score_pct"),
                uniqueness.get("score_pct"),
            ]),
            "note": "Overall score is the average of all available (non-null) dimension scores.",
        },
    }

def _format_for_ui(scan_result: Dict[str, Any]) -> Dict[str, Any]:
    dims = scan_result["dimensions"]

    def pct(v):
        return round(v, 0) if isinstance(v, (int, float)) else None

    accuracy_score = pct(dims["accuracy"].get("score_pct"))
    accuracy_dict = {
        "score": accuracy_score,
        "method": "Manual"
    }
    if accuracy_score is None:
        accuracy_dict["status"] = "Needs audit"

    return {
        "dataset": scan_result["table"],
        "updated_at": _utc_now_iso(),

        "dimensions": {
            "completeness": {
                "score": pct(dims["completeness"].get("score_pct")),
                "method": "Automated"
            },
            "consistency": {
                "score": pct(dims["consistency"].get("score_pct")),
                "method": "Automated"
            },
            "validity": {
                "score": pct(dims["validity"].get("score_pct")),
                "method": "Semi-Auto"
            },
            "uniqueness": {
                "score": pct(dims["uniqueness"].get("score_pct")),
                "method": "Automated"
            },
            "timeliness": {
                "score": pct(dims["timeliness"].get("score_pct")),
                "method": "Semi-Auto"
            },
            "accuracy": accuracy_dict
        }
    }


def _calculate_overall_data_quality(formatted_tables: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Calculate overall data quality scores across all tables and dimensions.
    Returns aggregated scores for each dimension and an overall score.
    """
    def pct(v):
        return round(v, 0) if isinstance(v, (int, float)) else None

    # Collect scores for each dimension across all tables
    completeness_scores = []
    consistency_scores = []
    validity_scores = []
    uniqueness_scores = []
    timeliness_scores = []
    
    for table in formatted_tables:
        if "error" not in table and "dimensions" in table:
            dims = table["dimensions"]
            
            if "completeness" in dims and dims["completeness"].get("score") is not None:
                completeness_scores.append(dims["completeness"]["score"])
            if "consistency" in dims and dims["consistency"].get("score") is not None:
                consistency_scores.append(dims["consistency"]["score"])
            if "validity" in dims and dims["validity"].get("score") is not None:
                validity_scores.append(dims["validity"]["score"])
            if "uniqueness" in dims and dims["uniqueness"].get("score") is not None:
                uniqueness_scores.append(dims["uniqueness"]["score"])
            if "timeliness" in dims and dims["timeliness"].get("score") is not None:
                timeliness_scores.append(dims["timeliness"]["score"])
    
    # Calculate average scores per dimension
    overall_completeness = pct(sum(completeness_scores) / len(completeness_scores)) if completeness_scores else None
    overall_consistency = pct(sum(consistency_scores) / len(consistency_scores)) if consistency_scores else None
    overall_validity = pct(sum(validity_scores) / len(validity_scores)) if validity_scores else None
    overall_uniqueness = pct(sum(uniqueness_scores) / len(uniqueness_scores)) if uniqueness_scores else None
    overall_timeliness = pct(sum(timeliness_scores) / len(timeliness_scores)) if timeliness_scores else None
    
    # Calculate overall score (average of all dimension scores)
    dimension_scores = [s for s in [overall_completeness, overall_consistency, overall_validity, 
                                     overall_uniqueness, overall_timeliness] if s is not None]
    overall_score = pct(sum(dimension_scores) / len(dimension_scores)) if dimension_scores else None
    
    accuracy_dict = {
        "score": None,
        "method": "Manual",
        "status": "Needs audit"
    }
    
    return {
        "dimensions": {
            "completeness": {
                "score": overall_completeness,
                "method": "Automated"
            },
            "consistency": {
                "score": overall_consistency,
                "method": "Automated"
            },
            "validity": {
                "score": overall_validity,
                "method": "Semi-Auto"
            },
            "uniqueness": {
                "score": overall_uniqueness,
                "method": "Automated"
            },
            "timeliness": {
                "score": overall_timeliness,
                "method": "Semi-Auto"
            },
            "accuracy": accuracy_dict
        },
        "overall_score": overall_score
    }

# -----------------------------
# Azure Function entrypoint
# -----------------------------
def main(req: func.HttpRequest) -> func.HttpResponse:
    """
    HTTP Trigger Azure Function for Data Quality Scanning.

    Query Parameters:
      - details: true/false - Include example problem keys (default: false)
      - max_examples: int - Max examples to return per check (default: 200, max: 1000)
      - scan_all: true/false - Scan all tables in database (default: false)
        If scan_all=true, DQ_TABLE is ignored and all tables are scanned.

    Returns JSON with:
      - run: metadata about the scan
      - tables: array of results for each table (if scan_all=true)
      - dimensions: results for each of the 6 data quality dimensions (if single table)
      - overall: aggregated score
    """
    started_at = _utc_now_iso()
    include_examples = (req.params.get("details", "false") or "").lower() in ("1", "true", "yes")
    max_examples = _safe_int(req.params.get("max_examples"), 200)
    max_examples = max(0, min(max_examples, 1000))
    scan_all = (req.params.get("scan_all", "false") or "").lower() in ("1", "true", "yes")

    try:
        cfg = _load_config(req)

        with _get_connection() as conn:
            cursor = conn.cursor()

            # If scan_all is requested, discover and scan all tables
            if scan_all:
                schema_filter = cfg.get("schema", "dbo")
                all_tables = _fetch_all_tables(cursor, schema_filter if schema_filter != "dbo" else None)
                
                if not all_tables:
                    return func.HttpResponse(
                        body=json.dumps({
                            "error": "No tables found in database",
                            "schema_filter": schema_filter if schema_filter != "dbo" else None
                        }),
                        status_code=404,
                        mimetype="application/json",
                    )
                
                logging.info("Scanning all tables: %d tables found", len(all_tables))
                
                table_results = []
                all_scores = []
                
                for schema, table in all_tables:
                    try:
                        logging.info("Scanning table: %s.%s", schema, table)
                        result = _scan_single_table(
                            cursor=cursor,
                            schema=schema,
                            table=table,
                            cfg=cfg,
                            include_examples=include_examples,
                            max_examples=max_examples,
                        )
                        
                        # Skip tables with errors
                        if "error" not in result:
                            table_results.append(result)
                            overall_score = result.get("overall", {}).get("score_pct")
                            if overall_score is not None:
                                all_scores.append(overall_score)
                        else:
                            table_results.append(result)
                            logging.warning("Skipped table %s.%s: %s", schema, table, result.get("error"))
                    except Exception as e:
                        logging.exception("Error scanning table %s.%s", schema, table)
                        table_results.append({
                            "table": f"{schema}.{table}",
                            "error": str(e),
                        })
                
                # Build aggregated response
                response = {
                    "run": {
                        "started_at_utc": started_at,
                        "finished_at_utc": _utc_now_iso(),
                        "scan_mode": "all_tables",
                        "tables_scanned": len(table_results),
                        "tables_successful": len([t for t in table_results if "error" not in t]),
                        "include_examples": include_examples,
                        "max_examples": max_examples,
                    },
                    "tables": table_results,
                    "overall": {
                        "score_pct": _average_score(all_scores) if all_scores else None,
                        "note": "Overall score is the average of all table scores.",
                    },
                }
                
                logging.info("Data quality scan completed for all tables - Overall: %s%%", 
                           response["overall"]["score_pct"])
                
                # Format each table result for UI
                formatted_tables = []
                for table_result in table_results:
                    if "error" not in table_result:
                        formatted_tables.append(_format_for_ui(table_result))
                    else:
                        # Keep error results as-is
                        formatted_tables.append({
                            "dataset": table_result.get("table", "unknown"),
                            "error": table_result.get("error")
                        })
                
                # Calculate overall data quality across all tables and dimensions
                overall_data_quality = _calculate_overall_data_quality(formatted_tables)
                
                ui_response = {
                    "run": response["run"],
                    "overall_data_quality": overall_data_quality,
                    "tables": formatted_tables,
                    "overall": response["overall"]
                }
                
                return func.HttpResponse(
                    body=json.dumps(ui_response, default=str, indent=2),
                    status_code=200,
                    mimetype="application/json"
                )
            
            # Single table scan (original behavior)
            table = cfg.get("table")
            schema = cfg.get("schema", "dbo")

            if not table:
                return func.HttpResponse(
                    body=json.dumps({
                        "error": "Missing table configuration",
                        "help": "Set DQ_TABLE environment variable, provide 'table' in DQ_CONFIG_JSON, or use scan_all=true to scan all tables"
                    }),
                    status_code=400,
                    mimetype="application/json",
                )

            schema, table = _parse_table(str(table), default_schema=str(schema))
            logging.info("Data quality scan starting for %s.%s", schema, table)

            result = _scan_single_table(
                cursor=cursor,
                schema=schema,
                table=table,
                cfg=cfg,
                include_examples=include_examples,
                max_examples=max_examples,
            )
            
            if "error" in result:
                return func.HttpResponse(
                    body=json.dumps(result),
                    status_code=404,
                    mimetype="application/json",
                )

            # Build response for single table
            response = {
                "run": {
                    "started_at_utc": started_at,
                    "finished_at_utc": _utc_now_iso(),
                    "scan_mode": "single_table",
                    "table": result["table"],
                    "row_count": result["row_count"],
                    "column_count": result["column_count"],
                    "primary_key": result["primary_key"],
                    "include_examples": include_examples,
                    "max_examples": max_examples,
                },
                "dimensions": result["dimensions"],
                "overall": result["overall"],
            }

            logging.info("Data quality scan completed for %s.%s - Overall: %s%%",
                         schema, table, response["overall"]["score_pct"])
            
            ui_response = _format_for_ui(result)
            return func.HttpResponse(
                body=json.dumps(ui_response, default=str, indent=2),
                status_code=200,
                mimetype="application/json"
            )

    except ValueError as ve:
        logging.warning("Bad request/config: %s", ve)
        return func.HttpResponse(
            body=json.dumps({"error": str(ve)}),
            status_code=400,
            mimetype="application/json",
        )
    except pyodbc.Error as db_err:
        logging.error("Database error: %s", db_err)
        return func.HttpResponse(
            body=json.dumps({"error": f"Database error: {db_err}"}),
            status_code=500,
            mimetype="application/json",
        )
    except Exception as e:
        logging.exception("Data quality scan failed")
        return func.HttpResponse(
            body=json.dumps({"error": f"Scan failed: {e}"}),
            status_code=500,
            mimetype="application/json",
        )

