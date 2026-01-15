"""
Enterprise IQ - Database Connection Module
Handles Azure SQL database connections and utilities

This module provides:
- Connection management for Azure SQL
- Environment variable configuration
- Query execution helpers
"""

import os
import pyodbc
from typing import Optional, List, Dict, Any
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


class DatabaseConfig:
    """Configuration class for database connection settings"""

    def __init__(self):
        # Try to load from environment variables first
        self.server = os.getenv("AZURE_SQL_SERVER", "")
        self.database = os.getenv("AZURE_SQL_DATABASE", "")
        self.username = os.getenv("AZURE_SQL_USERNAME", "")
        self.password = os.getenv("AZURE_SQL_PASSWORD", "")
        self.driver = os.getenv("AZURE_SQL_DRIVER", "{ODBC Driver 18 for SQL Server}")

        # Also check for SQL_CONNECTION_STRING (used in Azure Functions)
        self.connection_string = os.getenv("SQL_CONNECTION_STRING", "")

        # Freshness threshold for timeliness calculations
        self.freshness_hours = int(os.getenv("DQ_FRESHNESS_HOURS", "336"))

        # Default schema
        self.default_schema = os.getenv("DQ_SCHEMA", "dbo")

    def get_connection_string(self) -> str:
        """Build or return the connection string"""
        # If full connection string is provided, use it
        if self.connection_string:
            return self.connection_string

        # Otherwise build from components
        if not all([self.server, self.database, self.username, self.password]):
            raise ValueError(
                "Database configuration incomplete. "
                "Set SQL_CONNECTION_STRING or individual AZURE_SQL_* environment variables."
            )

        return (
            f"Driver={self.driver};"
            f"Server=tcp:{self.server},1433;"
            f"Database={self.database};"
            f"Uid={self.username};"
            f"Pwd={self.password};"
            f"Encrypt=yes;"
            f"TrustServerCertificate=yes;"
            f"Connection Timeout=30;"
        )


# Global configuration instance
_config: Optional[DatabaseConfig] = None


def get_config() -> DatabaseConfig:
    """Get the global database configuration"""
    global _config
    if _config is None:
        _config = DatabaseConfig()
    return _config


def get_db_connection() -> pyodbc.Connection:
    """
    Create and return a database connection

    Returns:
        pyodbc.Connection: Active database connection

    Raises:
        pyodbc.Error: If connection fails
    """
    config = get_config()
    conn_str = config.get_connection_string()

    try:
        connection = pyodbc.connect(conn_str, timeout=30)
        return connection
    except pyodbc.Error as e:
        raise ConnectionError(f"Failed to connect to database: {str(e)}")


def execute_query(query: str, params: Dict[str, Any] = None) -> List[Dict[str, Any]]:
    """
    Execute a query and return results as list of dictionaries

    Args:
        query: SQL query string
        params: Optional parameters for parameterized query

    Returns:
        List of dictionaries with column names as keys
    """
    conn = get_db_connection()
    cursor = conn.cursor()

    try:
        if params:
            # Convert dict params to tuple for pyodbc
            cursor.execute(query, tuple(params.values()))
        else:
            cursor.execute(query)

        # Get column names
        columns = [column[0] for column in cursor.description] if cursor.description else []

        # Fetch all results
        rows = cursor.fetchall()

        # Convert to list of dicts
        results = []
        for row in rows:
            results.append(dict(zip(columns, row)))

        return results
    finally:
        cursor.close()
        conn.close()


def execute_scalar(query: str, params: Dict[str, Any] = None) -> Any:
    """
    Execute a query and return a single scalar value

    Args:
        query: SQL query string
        params: Optional parameters

    Returns:
        Single value from the first column of the first row
    """
    conn = get_db_connection()
    cursor = conn.cursor()

    try:
        if params:
            cursor.execute(query, tuple(params.values()))
        else:
            cursor.execute(query)

        row = cursor.fetchone()
        return row[0] if row else None
    finally:
        cursor.close()
        conn.close()


def execute_non_query(query: str, params: Dict[str, Any] = None) -> int:
    """
    Execute a non-query (INSERT, UPDATE, DELETE) and return rows affected

    Args:
        query: SQL query string
        params: Optional parameters

    Returns:
        Number of rows affected
    """
    conn = get_db_connection()
    cursor = conn.cursor()

    try:
        if params:
            cursor.execute(query, tuple(params.values()))
        else:
            cursor.execute(query)

        conn.commit()
        return cursor.rowcount
    finally:
        cursor.close()
        conn.close()


def get_table_list(schema: str = None) -> List[Dict[str, Any]]:
    """
    Get list of all tables in the database

    Args:
        schema: Optional schema filter

    Returns:
        List of table info dictionaries
    """
    config = get_config()
    schema = schema or config.default_schema

    query = """
    SELECT
        t.TABLE_SCHEMA as schema_name,
        t.TABLE_NAME as table_name,
        (
            SELECT COUNT(*)
            FROM INFORMATION_SCHEMA.COLUMNS c
            WHERE c.TABLE_NAME = t.TABLE_NAME
            AND c.TABLE_SCHEMA = t.TABLE_SCHEMA
        ) as column_count
    FROM INFORMATION_SCHEMA.TABLES t
    WHERE t.TABLE_TYPE = 'BASE TABLE'
    """

    if schema:
        query += " AND t.TABLE_SCHEMA = ?"
        return execute_query(query, {"schema": schema})

    query += " ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME"
    return execute_query(query)


def get_column_metadata(table_name: str, schema_name: str = "dbo") -> List[Dict[str, Any]]:
    """
    Get column metadata for a table

    Args:
        table_name: Name of the table
        schema_name: Schema name (default: dbo)

    Returns:
        List of column info dictionaries
    """
    query = """
    SELECT
        c.COLUMN_NAME,
        c.DATA_TYPE,
        c.IS_NULLABLE,
        c.CHARACTER_MAXIMUM_LENGTH,
        c.NUMERIC_PRECISION,
        c.NUMERIC_SCALE,
        c.ORDINAL_POSITION,
        c.COLUMN_DEFAULT
    FROM INFORMATION_SCHEMA.COLUMNS c
    WHERE c.TABLE_NAME = ? AND c.TABLE_SCHEMA = ?
    ORDER BY c.ORDINAL_POSITION
    """

    return execute_query(query, {"table_name": table_name, "schema_name": schema_name})


def get_row_count(table_name: str, schema_name: str = "dbo") -> int:
    """
    Get row count for a table

    Args:
        table_name: Name of the table
        schema_name: Schema name (default: dbo)

    Returns:
        Number of rows in the table
    """
    # Use safe identifier formatting
    query = f"SELECT COUNT(*) FROM [{schema_name}].[{table_name}]"
    return execute_scalar(query) or 0


def get_primary_key_columns(table_name: str, schema_name: str = "dbo") -> List[str]:
    """
    Get primary key column names for a table

    Args:
        table_name: Name of the table
        schema_name: Schema name (default: dbo)

    Returns:
        List of primary key column names
    """
    query = """
    SELECT kcu.COLUMN_NAME
    FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
    JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
        ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
        AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
    WHERE tc.TABLE_NAME = ?
    AND tc.TABLE_SCHEMA = ?
    AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
    ORDER BY kcu.ORDINAL_POSITION
    """

    results = execute_query(query, {"table_name": table_name, "schema_name": schema_name})
    return [r['COLUMN_NAME'] for r in results]


def get_foreign_keys(table_name: str, schema_name: str = "dbo") -> List[Dict[str, Any]]:
    """
    Get foreign key relationships for a table

    Args:
        table_name: Name of the table
        schema_name: Schema name (default: dbo)

    Returns:
        List of foreign key info dictionaries
    """
    query = """
    SELECT
        COL_NAME(fc.parent_object_id, fc.parent_column_id) AS column_name,
        OBJECT_SCHEMA_NAME(f.referenced_object_id) AS referenced_schema,
        OBJECT_NAME(f.referenced_object_id) AS referenced_table,
        COL_NAME(fc.referenced_object_id, fc.referenced_column_id) AS referenced_column,
        f.name AS constraint_name
    FROM sys.foreign_keys AS f
    INNER JOIN sys.foreign_key_columns AS fc
        ON f.object_id = fc.constraint_object_id
    WHERE OBJECT_NAME(f.parent_object_id) = ?
    AND OBJECT_SCHEMA_NAME(f.parent_object_id) = ?
    """

    return execute_query(query, {"table_name": table_name, "schema_name": schema_name})


def test_connection() -> Dict[str, Any]:
    """
    Test database connection and return status

    Returns:
        Dictionary with connection status
    """
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT @@VERSION as version, GETUTCDATE() as server_time")
        row = cursor.fetchone()
        cursor.close()
        conn.close()

        return {
            "status": "connected",
            "server_version": row[0] if row else "Unknown",
            "server_time": str(row[1]) if row else "Unknown"
        }
    except Exception as e:
        return {
            "status": "disconnected",
            "error": str(e)
        }


# ============================================================================
# CLI Testing
# ============================================================================

if __name__ == "__main__":
    print("=" * 60)
    print("  Enterprise IQ - Database Connection Test")
    print("=" * 60)

    # Test connection
    print("\nTesting connection...")
    status = test_connection()

    if status["status"] == "connected":
        print(f"  Status: CONNECTED")
        print(f"  Server Time: {status.get('server_time', 'N/A')}")

        # List tables
        print("\nListing tables...")
        tables = get_table_list()
        for t in tables[:10]:  # Show first 10
            print(f"  - [{t['schema_name']}].[{t['table_name']}] ({t['column_count']} columns)")

        if len(tables) > 10:
            print(f"  ... and {len(tables) - 10} more tables")
    else:
        print(f"  Status: DISCONNECTED")
        print(f"  Error: {status.get('error', 'Unknown')}")
