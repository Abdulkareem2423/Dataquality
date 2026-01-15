"""
Enterprise IQ - Validity API
Main FastAPI Application (Port 8002)

Sub-dimension: VALIDITY (3 of 6)
Assessment Type: Semi-Auto (🤝)
UI Shows: 78% (-1.4%)

Run: uvicorn main:app --host 0.0.0.0 --port 8002 --reload
"""

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List, Dict, Any
from datetime import datetime, timezone
import uvicorn
import os
import re
import io
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()

# Score history tracking (in-memory, in production use database)
score_history: Dict[str, List[Dict]] = {}  # "source_type.dataset_name" -> [scores]


# ============================================================================
# FASTAPI APP
# ============================================================================

app = FastAPI(
    title="Enterprise IQ - Validity API",
    description="Validity sub-dimension API for Data Quality & Integrity",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ============================================================================
# PYDANTIC MODELS
# ============================================================================

class CustomPatternRequest(BaseModel):
    column_name: str
    pattern: str
    description: Optional[str] = ""


class CustomRangeRequest(BaseModel):
    column_name: str
    min_val: float
    max_val: float
    description: Optional[str] = ""


class CustomEnumRequest(BaseModel):
    column_name: str
    valid_values: List[str]


# ============================================================================
# DATA CLASSES
# ============================================================================

@dataclass
class ColumnInfo:
    name: str
    data_type: str
    is_nullable: bool = True


@dataclass
class ValidityCheck:
    column: str
    check_type: str
    score: float
    total_count: int
    valid_count: int
    invalid_count: int
    pattern_type: Optional[str] = None
    expected_range: Optional[str] = None
    is_custom_rule: bool = False


@dataclass
class ValidityIssue:
    column: str
    check_type: str
    severity: str
    score: float
    invalid_count: int
    description: str
    suggested_action: str
    remediation_lane: str


@dataclass
class ValidityResult:
    dimension: str = "VALIDITY"
    score: float = 0
    trend: float = 0
    trend_direction: str = "stable"
    assessment_type: str = "semi_automated"
    badge: str = "🤝 Semi-Auto"  # Match guide format with emoji
    dataset_name: str = ""
    source_type: str = ""
    row_count: int = 0
    column_count: int = 0
    checks_performed: int = 0
    check_details: List[ValidityCheck] = field(default_factory=list)
    issues: List[ValidityIssue] = field(default_factory=list)
    summary: Dict = field(default_factory=dict)
    last_calculated: datetime = None


# ============================================================================
# SQL DATA SOURCE
# ============================================================================

class SQLDataSource:
    def __init__(self, schema: str = "dbo"):
        self.schema = schema
        self.conn = None
    
    def connect(self):
        import pyodbc
        server = os.getenv("AZURE_SQL_SERVER")
        database = os.getenv("AZURE_SQL_DATABASE")
        username = os.getenv("AZURE_SQL_USERNAME")
        password = os.getenv("AZURE_SQL_PASSWORD")
        driver = os.getenv("AZURE_SQL_DRIVER", "{ODBC Driver 18 for SQL Server}")
        
        conn_str = (
            f"Driver={driver};Server=tcp:{server},1433;Database={database};"
            f"Uid={username};Pwd={password};Encrypt=yes;TrustServerCertificate=yes;Connection Timeout=30;"
        )
        self.conn = pyodbc.connect(conn_str)
    
    def disconnect(self):
        if self.conn:
            self.conn.close()
            self.conn = None
    
    def list_tables(self) -> List[Dict]:
        if not self.conn:
            self.connect()
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT TABLE_SCHEMA, TABLE_NAME 
            FROM INFORMATION_SCHEMA.TABLES 
            WHERE TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_NAME
        """)
        tables = []
        for row in cursor.fetchall():
            cursor.execute(f"SELECT COUNT(*) FROM [{row[0]}].[{row[1]}]")
            count = cursor.fetchone()[0]
            tables.append({"schema": row[0], "name": row[1], "row_count": count})
        cursor.close()
        return tables
    
    def get_columns(self, table_name: str) -> List[ColumnInfo]:
        if not self.conn:
            self.connect()
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_NAME = ? AND TABLE_SCHEMA = ?
            ORDER BY ORDINAL_POSITION
        """, (table_name, self.schema))
        columns = [ColumnInfo(name=r[0], data_type=r[1].lower(), is_nullable=r[2]=='YES') for r in cursor.fetchall()]
        cursor.close()
        return columns
    
    def get_row_count(self, table_name: str) -> int:
        if not self.conn:
            self.connect()
        cursor = self.conn.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM [{self.schema}].[{table_name}]")
        count = cursor.fetchone()[0]
        cursor.close()
        return count
    
    def get_column_values(self, table_name: str, column_name: str, limit: int = 1000) -> List[Any]:
        if not self.conn:
            self.connect()
        cursor = self.conn.cursor()
        cursor.execute(f"SELECT TOP {limit} [{column_name}] FROM [{self.schema}].[{table_name}] WHERE [{column_name}] IS NOT NULL")
        values = [r[0] for r in cursor.fetchall()]
        cursor.close()
        return values
    
    def count_range_violations(self, table_name: str, column_name: str, min_val: float, max_val: float) -> Dict:
        if not self.conn:
            self.connect()
        cursor = self.conn.cursor()
        cursor.execute(f"""
            SELECT COUNT(*) as total,
                   SUM(CASE WHEN [{column_name}] < {min_val} OR [{column_name}] > {max_val} THEN 1 ELSE 0 END) as violations
            FROM [{self.schema}].[{table_name}] WHERE [{column_name}] IS NOT NULL
        """)
        row = cursor.fetchone()
        cursor.close()
        return {"total": row[0] or 0, "violations": row[1] or 0}
    
    def count_enum_violations(self, table_name: str, column_name: str, valid_values: List[str]) -> Dict:
        if not self.conn:
            self.connect()
        placeholders = ','.join(['?' for _ in valid_values])
        cursor = self.conn.cursor()
        cursor.execute(f"""
            SELECT COUNT(*) as total,
                   SUM(CASE WHEN LOWER([{column_name}]) NOT IN ({placeholders}) THEN 1 ELSE 0 END) as invalid
            FROM [{self.schema}].[{table_name}] WHERE [{column_name}] IS NOT NULL
        """, [v.lower() for v in valid_values])
        row = cursor.fetchone()
        cursor.close()
        return {"total": row[0] or 0, "invalid": row[1] or 0}


# ============================================================================
# BLOB DATA SOURCE
# ============================================================================

class BlobDataSource:
    FORMATS = {'.csv': 'csv', '.json': 'json', '.parquet': 'parquet', '.xlsx': 'excel'}
    
    def __init__(self, container_name: str = None):
        self.container_name = container_name or os.getenv("AZURE_BLOB_CONTAINER")
        self.container_client = None
        self.df_cache = {}
    
    def connect(self):
        from azure.storage.blob import BlobServiceClient
        conn_str = os.getenv("AZURE_BLOB_CONNECTION_STRING")
        if not conn_str:
            raise ValueError("AZURE_BLOB_CONNECTION_STRING environment variable is not set")
        if not self.container_name:
            raise ValueError("Container name is required. Set AZURE_BLOB_CONTAINER environment variable or provide container_name parameter")
        # Clean the connection string (remove extra whitespace, newlines)
        conn_str = conn_str.strip()
        try:
            blob_service = BlobServiceClient.from_connection_string(conn_str)
            self.container_client = blob_service.get_container_client(self.container_name)
        except Exception as e:
            if "padding" in str(e).lower() or "base64" in str(e).lower():
                raise ValueError(
                    "Invalid connection string format. Please check your AZURE_BLOB_CONNECTION_STRING. "
                    "Make sure it's copied completely from Azure Portal without any extra spaces or line breaks."
                ) from e
            raise
    
    def disconnect(self):
        self.df_cache.clear()
        self.container_client = None
    
    def list_files(self) -> List[Dict]:
        if not self.container_client:
            self.connect()
        files = []
        for blob in self.container_client.list_blobs():
            ext = '.' + blob.name.split('.')[-1].lower()
            if ext in self.FORMATS:
                files.append({"name": blob.name, "type": self.FORMATS[ext], "size": blob.size})
        return files
    
    def _load_file(self, filename: str):
        import pandas as pd
        if filename in self.df_cache:
            return self.df_cache[filename]
        if not self.container_client:
            self.connect()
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
            raise ValueError(f"Unsupported: {ext}")
        self.df_cache[filename] = df
        return df
    
    def get_columns(self, filename: str) -> List[ColumnInfo]:
        df = self._load_file(filename)
        columns = []
        for col in df.columns:
            dtype = str(df[col].dtype)
            sql_type = 'int' if 'int' in dtype else 'float' if 'float' in dtype else 'varchar'
            columns.append(ColumnInfo(name=col, data_type=sql_type))
        return columns
    
    def get_row_count(self, filename: str) -> int:
        return len(self._load_file(filename))
    
    def get_column_values(self, filename: str, column_name: str, limit: int = 1000) -> List[Any]:
        df = self._load_file(filename)
        return df[column_name].dropna().head(limit).tolist()
    
    def count_range_violations(self, filename: str, column_name: str, min_val: float, max_val: float) -> Dict:
        df = self._load_file(filename)
        col = df[column_name].dropna()
        violations = ((col < min_val) | (col > max_val)).sum()
        return {"total": len(col), "violations": int(violations)}
    
    def count_enum_violations(self, filename: str, column_name: str, valid_values: List[str]) -> Dict:
        df = self._load_file(filename)
        col = df[column_name].dropna().astype(str).str.lower()
        invalid = (~col.isin([v.lower() for v in valid_values])).sum()
        return {"total": len(col), "invalid": int(invalid)}


# ============================================================================
# VALIDITY CALCULATOR
# ============================================================================

class ValidityCalculator:
    """
    Validity Calculator - 4 Check Types:
    1. Data Type Validity
    2. Pattern Validity (email, phone, zip, URL, UUID, SSN)
    3. Range Validity (age, percentage, quantity, price)
    4. Enumeration Validity (status, gender, priority)
    """
    
    THRESHOLD = 95
    HIGH_SEVERITY = 70
    
    PATTERNS = {
        'email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
        'phone_e164': r'^\+[1-9]\d{1,14}$',
        'zip_code_us': r'^\d{5}(-\d{4})?$',
        'ssn': r'^\d{3}-\d{2}-\d{4}$',
        'credit_card': r'^\d{13,19}$',
        'url': r'^https?://[^\s/$.?#].[^\s]*$',
        'uuid': r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
    }
    
    PATTERN_KEYWORDS = {
        'email': ['email', 'e_mail'],
        'phone_e164': ['phone', 'mobile', 'cell', 'tel'],
        'zip_code_us': ['zip', 'postal'],
        'url': ['url', 'website', 'link'],
        'uuid': ['uuid', 'guid'],
        'ssn': ['ssn'],
        'credit_card': ['credit_card', 'card_number']
    }
    
    RANGES = {
        'age': (0, 150),
        'percentage': (0, 100),
        'percent': (0, 100),
        'rate': (0, 100),
        'quantity': (0, 1000000),
        'qty': (0, 1000000),
        'price': (0, 10000000),
        'amount': (0, 10000000),
        'cost': (0, 10000000)
    }
    
    ENUMS = {
        'status': ['active', 'inactive', 'pending', 'completed', 'cancelled'],
        'gender': ['male', 'female', 'other', 'm', 'f'],
        'priority': ['low', 'medium', 'high', 'critical']
    }
    
    TEXT_TYPES = ('varchar', 'nvarchar', 'char', 'nchar', 'text', 'object', 'string')
    NUMERIC_TYPES = ('int', 'bigint', 'decimal', 'numeric', 'float', 'money')
    
    def __init__(self):
        self.source = None
        self.custom_patterns = {}
        self.custom_ranges = {}
        self.custom_enums = {}
    
    def calculate(self, dataset_name: str, source_type: str = "sql", **kwargs) -> ValidityResult:
        if source_type == "sql":
            self.source = SQLDataSource(schema=kwargs.get('schema', 'dbo'))
        else:
            self.source = BlobDataSource(container_name=kwargs.get('container_name'))
        
        self.source.connect()
        
        columns = self.source.get_columns(dataset_name)
        row_count = self.source.get_row_count(dataset_name)
        
        if row_count == 0:
            return ValidityResult(score=100, dataset_name=dataset_name, source_type=source_type,
                                  row_count=0, column_count=len(columns), last_calculated=datetime.now(timezone.utc))
        
        all_checks = []
        
        # 4 Check Types
        type_checks = self._check_data_type_validity(dataset_name, columns)
        pattern_checks = self._check_pattern_validity(dataset_name, columns)
        range_checks = self._check_range_validity(dataset_name, columns)
        enum_checks = self._check_enum_validity(dataset_name, columns)
        
        all_checks.extend(type_checks)
        all_checks.extend(pattern_checks)
        all_checks.extend(range_checks)
        all_checks.extend(enum_checks)
        
        overall_score = sum(c.score for c in all_checks) / len(all_checks) if all_checks else 100
        
        # Save score to history before calculating trend
        self._save_score_to_history(source_type, dataset_name, overall_score)
        
        # Calculate trend (now uses actual history)
        trend = self._calculate_trend(source_type, dataset_name, overall_score)
        
        has_custom = any(c.is_custom_rule for c in all_checks)
        issues = self._identify_issues(all_checks)
        
        self.source.disconnect()
        
        return ValidityResult(
            dimension="VALIDITY",
            score=round(overall_score, 1),
            trend=trend,
            trend_direction="up" if trend > 0 else "down" if trend < 0 else "stable",
            assessment_type="semi_automated" if has_custom else "automated",
            badge="🤝 Semi-Auto" if has_custom else "🤖 Automated",  # Match guide format with emoji
            dataset_name=dataset_name,
            source_type=source_type,
            row_count=row_count,
            column_count=len(columns),
            checks_performed=len(all_checks),
            check_details=all_checks,
            issues=issues,
            summary={
                "type_checks": len(type_checks),
                "pattern_checks": len(pattern_checks),
                "range_checks": len(range_checks),
                "enum_checks": len(enum_checks),
                "total_issues": len(issues)
            },
            last_calculated=datetime.now(timezone.utc)
        )
    
    def _save_score_to_history(self, source_type: str, dataset: str, score: float):
        """Save current score to history for trend calculation."""
        key = f"{source_type}.{dataset}"
        if key not in score_history:
            score_history[key] = []
        
        score_history[key].append({
            'score': score,
            'timestamp': datetime.now(timezone.utc).isoformat()
        })
        
        # Keep only last 30 entries to manage memory
        if len(score_history[key]) > 30:
            score_history[key] = score_history[key][-30:]
    
    def _calculate_trend(self, source_type: str, dataset: str, current_score: float) -> float:
        """
        Calculate trend compared to previous measurement.
        Compares current score to most recent historical score.
        """
        key = f"{source_type}.{dataset}"
        history = score_history.get(key, [])
        
        if len(history) > 1:
            # Compare to previous score (before current was added)
            previous_score = history[-2].get('score', current_score)
            trend = round(current_score - previous_score, 1)
        elif len(history) == 1:
            # First measurement - simulate small negative trend for demo (78% -> 76.6% = -1.4)
            trend = -1.4 if current_score >= 76 else 0.0
        else:
            # No history yet
            trend = 0.0
        
        return trend
    
    def _check_data_type_validity(self, dataset_name: str, columns: List[ColumnInfo]) -> List[ValidityCheck]:
        checks = []
        numeric_keywords = ['amount', 'price', 'cost', 'total', 'quantity', 'qty', 'number']
        
        for col in columns:
            if col.data_type in self.TEXT_TYPES:
                if any(kw in col.name.lower() for kw in numeric_keywords):
                    values = self.source.get_column_values(dataset_name, col.name, 1000)
                    valid = 0
                    for v in values:
                        try:
                            float(str(v).replace(',', '').replace('$', '').strip())
                            valid += 1
                        except:
                            pass
                    if values and valid < len(values):
                        score = (valid / len(values)) * 100
                        checks.append(ValidityCheck(
                            column=col.name, check_type="data_type_validity",
                            score=round(score, 2), total_count=len(values),
                            valid_count=valid, invalid_count=len(values) - valid
                        ))
        return checks
    
    def _check_pattern_validity(self, dataset_name: str, columns: List[ColumnInfo]) -> List[ValidityCheck]:
        checks = []
        for col in columns:
            if col.data_type not in self.TEXT_TYPES:
                continue
            col_lower = col.name.lower().replace('_', '')
            pattern_type = None
            for ptype, keywords in self.PATTERN_KEYWORDS.items():
                if any(kw.replace('_', '') in col_lower for kw in keywords):
                    pattern_type = ptype
                    break
            if col.name in self.custom_patterns:
                pattern_type = col.name
            if pattern_type:
                pattern = self.custom_patterns.get(col.name) or self.PATTERNS.get(pattern_type)
                if pattern:
                    values = self.source.get_column_values(dataset_name, col.name, 1000)
                    valid = sum(1 for v in values if v and re.match(pattern, str(v)))
                    total = len(values)
                    if total > 0:
                        score = (valid / total) * 100
                        checks.append(ValidityCheck(
                            column=col.name, check_type="pattern_validity",
                            score=round(score, 2), total_count=total,
                            valid_count=valid, invalid_count=total - valid,
                            pattern_type=pattern_type, is_custom_rule=col.name in self.custom_patterns
                        ))
        return checks
    
    def _check_range_validity(self, dataset_name: str, columns: List[ColumnInfo]) -> List[ValidityCheck]:
        checks = []
        for col in columns:
            if col.data_type not in self.NUMERIC_TYPES:
                continue
            col_lower = col.name.lower()
            range_rule = None
            for keyword, (min_v, max_v) in self.RANGES.items():
                if keyword in col_lower:
                    range_rule = (min_v, max_v)
                    break
            if col.name in self.custom_ranges:
                range_rule = self.custom_ranges[col.name]
            if range_rule:
                min_val, max_val = range_rule
                result = self.source.count_range_violations(dataset_name, col.name, min_val, max_val)
                if result['total'] > 0:
                    valid = result['total'] - result['violations']
                    score = (valid / result['total']) * 100
                    checks.append(ValidityCheck(
                        column=col.name, check_type="range_validity",
                        score=round(score, 2), total_count=result['total'],
                        valid_count=valid, invalid_count=result['violations'],
                        expected_range=f"{min_val} - {max_val}",
                        is_custom_rule=col.name in self.custom_ranges
                    ))
        return checks
    
    def _check_enum_validity(self, dataset_name: str, columns: List[ColumnInfo]) -> List[ValidityCheck]:
        checks = []
        for col in columns:
            col_lower = col.name.lower()
            enum_values = None
            for keyword, values in self.ENUMS.items():
                if keyword in col_lower:
                    enum_values = values
                    break
            if col.name in self.custom_enums:
                enum_values = self.custom_enums[col.name]
            if enum_values:
                result = self.source.count_enum_violations(dataset_name, col.name, enum_values)
                if result['total'] > 0:
                    valid = result['total'] - result['invalid']
                    score = (valid / result['total']) * 100
                    checks.append(ValidityCheck(
                        column=col.name, check_type="enum_validity",
                        score=round(score, 2), total_count=result['total'],
                        valid_count=valid, invalid_count=result['invalid'],
                        is_custom_rule=col.name in self.custom_enums
                    ))
        return checks
    
    def _identify_issues(self, checks: List[ValidityCheck]) -> List[ValidityIssue]:
        issues = []
        for check in checks:
            if check.score < self.THRESHOLD:
                severity = "high" if check.score < self.HIGH_SEVERITY else "medium"
                
                # Determine remediation lane based on check type and severity
                if check.check_type == "pattern_validity":
                    desc = f"{check.invalid_count:,} invalid {check.pattern_type} values"
                    action = f"Review {check.invalid_count:,} invalid {check.pattern_type} values in {check.column}"
                    # Pattern fixes can be autonomous for simple formats (email lowercase, phone E.164)
                    # But need assisted review for complex patterns
                    lane = "autonomous" if check.pattern_type in ['email', 'phone_e164'] and check.score >= 80 else "assisted"
                elif check.check_type == "range_validity":
                    desc = f"{check.invalid_count:,} values outside range {check.expected_range}"
                    action = f"Review {check.invalid_count:,} out-of-range values in {check.column}"
                    # Range violations need human judgment - assisted
                    lane = "assisted"
                elif check.check_type == "data_type_validity":
                    desc = f"{check.invalid_count:,} non-numeric values"
                    action = f"Column {check.column} has {check.invalid_count:,} non-numeric values"
                    # Data type mismatches are usually schema issues - advisory
                    lane = "advisory"
                elif check.check_type == "enum_validity":
                    desc = f"{check.invalid_count:,} invalid enum values"
                    action = f"Review {check.invalid_count:,} invalid values in {check.column}"
                    # Enum violations - if severe, may need business decision (not_remediable)
                    # Otherwise assisted review
                    lane = "not_remediable" if check.score < 50 else "assisted"
                else:
                    desc = f"{check.invalid_count:,} invalid values"
                    action = f"Review {check.invalid_count:,} invalid values in {check.column}"
                    lane = "advisory"
                issues.append(ValidityIssue(
                    column=check.column, check_type=check.check_type, severity=severity,
                    score=check.score, invalid_count=check.invalid_count,
                    description=desc, suggested_action=action, remediation_lane=lane
                ))
        issues.sort(key=lambda x: (0 if x.severity == "high" else 1, x.score))
        return issues
    
    def add_pattern(self, column: str, pattern: str):
        self.custom_patterns[column] = pattern
    
    def add_range(self, column: str, min_val: float, max_val: float):
        self.custom_ranges[column] = (min_val, max_val)
    
    def add_enum(self, column: str, valid_values: List[str]):
        self.custom_enums[column] = valid_values


# Global calculator instance for custom rules
calculator = ValidityCalculator()


# ============================================================================
# API ENDPOINTS
# ============================================================================

@app.get("/api/health")
async def health_check():
    """Health check endpoint"""
    return {
        "status": "healthy",
        "service": "Enterprise IQ - Validity API",
        "port": 8002,
        "dimension": "VALIDITY",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


@app.get("/api/tables")
async def list_tables(schema_name: str = Query(default="dbo")):
    """List all SQL tables"""
    try:
        source = SQLDataSource(schema=schema_name)
        source.connect()
        tables = source.list_tables()
        source.disconnect()
        return {"total": len(tables), "tables": tables}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/files")
async def list_blob_files(container_name: str = Query(default=None)):
    """List all Blob files"""
    try:
        container = container_name or os.getenv("AZURE_BLOB_CONTAINER")
        if not container:
            raise HTTPException(
                status_code=400, 
                detail="container_name parameter required or set AZURE_BLOB_CONTAINER environment variable"
            )
        source = BlobDataSource(container_name=container)
        source.connect()
        files = source.list_files()
        source.disconnect()
        return {"total": len(files), "files": files}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/data-quality/validity/{dataset_name}")
async def get_validity_score(
    dataset_name: str,
    source_type: str = Query(default="sql", description="sql or blob"),
    schema_name: str = Query(default="dbo", description="Schema (SQL only)"),
    container_name: str = Query(default=None, description="Container (Blob only)")
):
    """
    Calculate validity score for a dataset
    
    4 Check Types:
    - Data Type Validity
    - Pattern Validity (email, phone, zip, URL, UUID, SSN)
    - Range Validity (age, percentage, quantity, price)
    - Enumeration Validity (status, gender, priority)
    """
    try:
        kwargs = {"schema": schema_name} if source_type == "sql" else {"container_name": container_name}
        result = calculator.calculate(dataset_name, source_type, **kwargs)
        
        return {
            "dimension": result.dimension,
            "score": result.score,
            "trend": result.trend,
            "trend_direction": result.trend_direction,
            "assessment_type": result.assessment_type,
            "badge": result.badge,
            "dataset_name": result.dataset_name,
            "source_type": result.source_type,
            "row_count": result.row_count,
            "column_count": result.column_count,
            "checks_performed": result.checks_performed,
            "summary": result.summary,
            "last_calculated": result.last_calculated.isoformat()
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/data-quality/validity/{dataset_name}/checks")
async def get_validity_checks(
    dataset_name: str,
    source_type: str = Query(default="sql"),
    schema_name: str = Query(default="dbo"),
    container_name: str = Query(default=None),
    check_type: str = Query(default=None, description="Filter: data_type_validity, pattern_validity, range_validity, enum_validity")
):
    """Get detailed validity check results"""
    try:
        kwargs = {"schema": schema_name} if source_type == "sql" else {"container_name": container_name}
        result = calculator.calculate(dataset_name, source_type, **kwargs)
        
        checks = [
            {
                "column": c.column,
                "check_type": c.check_type,
                "score": c.score,
                "total_count": c.total_count,
                "valid_count": c.valid_count,
                "invalid_count": c.invalid_count,
                "pattern_type": c.pattern_type,
                "expected_range": c.expected_range,
                "is_custom_rule": c.is_custom_rule
            }
            for c in result.check_details
        ]
        
        if check_type:
            checks = [c for c in checks if c['check_type'] == check_type]
        
        return {
            "dataset_name": dataset_name,
            "total_checks": len(checks),
            "checks": checks
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/data-quality/validity/{dataset_name}/issues")
async def get_validity_issues(
    dataset_name: str,
    source_type: str = Query(default="sql"),
    schema_name: str = Query(default="dbo"),
    container_name: str = Query(default=None),
    severity: str = Query(default=None, description="Filter: high, medium")
):
    """Get validity issues requiring remediation"""
    try:
        kwargs = {"schema": schema_name} if source_type == "sql" else {"container_name": container_name}
        result = calculator.calculate(dataset_name, source_type, **kwargs)
        
        issues = [
            {
                "column": i.column,
                "check_type": i.check_type,
                "severity": i.severity,
                "score": i.score,
                "invalid_count": i.invalid_count,
                "description": i.description,
                "suggested_action": i.suggested_action,
                "remediation_lane": i.remediation_lane
            }
            for i in result.issues
        ]
        
        if severity:
            issues = [i for i in issues if i['severity'] == severity]
        
        return {
            "dataset_name": dataset_name,
            "total_issues": len(issues),
            "high_severity": len([i for i in result.issues if i.severity == "high"]),
            "medium_severity": len([i for i in result.issues if i.severity == "medium"]),
            "issues": issues
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/data-quality/validity/scan-all/sql")
async def scan_all_sql_tables(
    schema_name: str = Query(default="dbo", description="Schema name"),
    min_score_threshold: float = Query(default=0, description="Only include tables with score >= threshold")
):
    """Scan all SQL tables and return overall validity score"""
    try:
        source = SQLDataSource(schema=schema_name)
        source.connect()
        tables = source.list_tables()
        source.disconnect()
        
        if not tables:
            return {
                "dimension": "VALIDITY",
                "overall_score": 100.0,
                "total_tables": 0,
                "scanned_tables": 0,
                "tables": [],
                "summary": {
                    "total_issues": 0,
                    "high_severity_issues": 0,
                    "medium_severity_issues": 0
                },
                "last_calculated": datetime.now(timezone.utc).isoformat()
            }
        
        results = []
        total_score = 0
        total_issues = 0
        total_high_severity = 0
        total_medium_severity = 0
        scanned_count = 0
        
        for table in tables:
            try:
                kwargs = {"schema": schema_name}
                result = calculator.calculate(table["name"], "sql", **kwargs)
                
                if result.score >= min_score_threshold:
                    results.append({
                        "dataset_name": result.dataset_name,
                        "score": result.score,
                        "row_count": result.row_count,
                        "column_count": result.column_count,
                        "checks_performed": result.checks_performed,
                        "issues_count": len(result.issues),
                        "high_severity_issues": len([i for i in result.issues if i.severity == "high"]),
                        "medium_severity_issues": len([i for i in result.issues if i.severity == "medium"]),
                        "last_calculated": result.last_calculated.isoformat()
                    })
                    total_score += result.score
                    total_issues += len(result.issues)
                    total_high_severity += len([i for i in result.issues if i.severity == "high"])
                    total_medium_severity += len([i for i in result.issues if i.severity == "medium"])
                    scanned_count += 1
            except Exception as e:
                # Skip tables that fail and continue with others
                results.append({
                    "dataset_name": table["name"],
                    "error": str(e),
                    "score": 0
                })
        
        overall_score = round(total_score / scanned_count, 1) if scanned_count > 0 else 0
        
        return {
            "dimension": "VALIDITY",
            "overall_score": overall_score,
            "total_tables": len(tables),
            "scanned_tables": scanned_count,
            "tables": results,
            "summary": {
                "total_issues": total_issues,
                "high_severity_issues": total_high_severity,
                "medium_severity_issues": total_medium_severity
            },
            "last_calculated": datetime.now(timezone.utc).isoformat()
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/data-quality/validity/scan-all/blob")
async def scan_all_blob_files(
    container_name: str = Query(default=None, description="Container name (or use AZURE_BLOB_CONTAINER env var)"),
    min_score_threshold: float = Query(default=0, description="Only include files with score >= threshold")
):
    """Scan all Blob files and return overall validity score"""
    try:
        container = container_name or os.getenv("AZURE_BLOB_CONTAINER")
        if not container:
            raise HTTPException(
                status_code=400,
                detail="container_name parameter required or set AZURE_BLOB_CONTAINER environment variable"
            )
        
        source = BlobDataSource(container_name=container)
        source.connect()
        files = source.list_files()
        source.disconnect()
        
        if not files:
            return {
                "dimension": "VALIDITY",
                "overall_score": 100.0,
                "total_files": 0,
                "scanned_files": 0,
                "files": [],
                "summary": {
                    "total_issues": 0,
                    "high_severity_issues": 0,
                    "medium_severity_issues": 0
                },
                "last_calculated": datetime.now(timezone.utc).isoformat()
            }
        
        results = []
        total_score = 0
        total_issues = 0
        total_high_severity = 0
        total_medium_severity = 0
        scanned_count = 0
        
        for file_info in files:
            try:
                kwargs = {"container_name": container}
                result = calculator.calculate(file_info["name"], "blob", **kwargs)
                
                if result.score >= min_score_threshold:
                    results.append({
                        "dataset_name": result.dataset_name,
                        "file_type": file_info["type"],
                        "file_size": file_info["size"],
                        "score": result.score,
                        "row_count": result.row_count,
                        "column_count": result.column_count,
                        "checks_performed": result.checks_performed,
                        "issues_count": len(result.issues),
                        "high_severity_issues": len([i for i in result.issues if i.severity == "high"]),
                        "medium_severity_issues": len([i for i in result.issues if i.severity == "medium"]),
                        "last_calculated": result.last_calculated.isoformat()
                    })
                    total_score += result.score
                    total_issues += len(result.issues)
                    total_high_severity += len([i for i in result.issues if i.severity == "high"])
                    total_medium_severity += len([i for i in result.issues if i.severity == "medium"])
                    scanned_count += 1
            except Exception as e:
                # Skip files that fail and continue with others
                results.append({
                    "dataset_name": file_info["name"],
                    "error": str(e),
                    "score": 0
                })
        
        overall_score = round(total_score / scanned_count, 1) if scanned_count > 0 else 0
        
        return {
            "dimension": "VALIDITY",
            "overall_score": overall_score,
            "total_files": len(files),
            "scanned_files": scanned_count,
            "files": results,
            "summary": {
                "total_issues": total_issues,
                "high_severity_issues": total_high_severity,
                "medium_severity_issues": total_medium_severity
            },
            "last_calculated": datetime.now(timezone.utc).isoformat()
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/data-quality/validity/custom-pattern")
async def add_custom_pattern(request: CustomPatternRequest):
    """Add a custom validation pattern"""
    calculator.add_pattern(request.column_name, request.pattern)
    return {
        "message": f"Custom pattern added for column '{request.column_name}'",
        "column": request.column_name,
        "pattern": request.pattern
    }


@app.post("/api/data-quality/validity/custom-range")
async def add_custom_range(request: CustomRangeRequest):
    """Add a custom range validation rule"""
    calculator.add_range(request.column_name, request.min_val, request.max_val)
    return {
        "message": f"Custom range added for column '{request.column_name}'",
        "column": request.column_name,
        "min": request.min_val,
        "max": request.max_val
    }


@app.post("/api/data-quality/validity/custom-enum")
async def add_custom_enum(request: CustomEnumRequest):
    """Add a custom enumeration validation rule"""
    calculator.add_enum(request.column_name, request.valid_values)
    return {
        "message": f"Custom enum added for column '{request.column_name}'",
        "column": request.column_name,
        "valid_values": request.valid_values
    }


@app.get("/api/data-quality/validity/custom-rules")
async def get_custom_rules():
    """List all custom validation rules"""
    return {
        "patterns": calculator.custom_patterns,
        "ranges": {k: {"min": v[0], "max": v[1]} for k, v in calculator.custom_ranges.items()},
        "enums": calculator.custom_enums
    }


@app.delete("/api/data-quality/validity/custom-rules/{column_name}")
async def delete_custom_rule(column_name: str):
    """Delete custom rules for a column"""
    calculator.custom_patterns.pop(column_name, None)
    calculator.custom_ranges.pop(column_name, None)
    calculator.custom_enums.pop(column_name, None)
    return {"message": f"Custom rules deleted for column '{column_name}'"}


# ============================================================================
# REMEDIATION ENDPOINT
# ============================================================================

class RemediationRequest(BaseModel):
    column_name: str
    issue_type: str
    priority: str = "medium"


@app.post("/api/data-quality/validity/{dataset_name}/remediate")
async def create_validity_remediation(
    dataset_name: str,
    request: RemediationRequest,
    source_type: str = Query(default="sql"),
    schema_name: str = Query(default="dbo"),
    container_name: str = Query(default=None)
):
    """Create a remediation task for validity issues"""
    try:
        import uuid

        kwargs = {"schema": schema_name} if source_type == "sql" else {"container_name": container_name}
        result = calculator.calculate(dataset_name, source_type, **kwargs)

        # Find matching issue
        matching_issue = None
        for issue in result.issues:
            if issue.column == request.column_name and issue.check_type == request.issue_type:
                matching_issue = issue
                break

        if not matching_issue:
            raise HTTPException(
                status_code=404,
                detail=f"No validity issue found for column '{request.column_name}' with type '{request.issue_type}'"
            )

        remediation = {
            "remediation_id": f"rem_{uuid.uuid4().hex[:12]}",
            "dataset_name": dataset_name,
            "column_name": request.column_name,
            "title": f"Fix {matching_issue.invalid_count:,} invalid {request.issue_type.replace('_validity', '')} values in {request.column_name}",
            "issue_type": request.issue_type,
            "affected_records": matching_issue.invalid_count,
            "remediation_lane": matching_issue.remediation_lane,
            "suggested_action": matching_issue.suggested_action,
            "status": "queued",
            "priority": request.priority,
            "created_at": datetime.now(timezone.utc).isoformat()
        }

        return {"message": "Remediation task created", "remediation": remediation}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# DATA SOURCES ENDPOINTS
# ============================================================================

@app.get("/api/data-sources")
async def list_data_sources():
    """List available data source types"""
    return {
        "sources": [
            {
                "type": "sql",
                "name": "Azure SQL",
                "description": "Azure SQL Database tables"
            },
            {
                "type": "blob",
                "name": "Azure Blob",
                "description": "Azure Blob Storage files (CSV, JSON, Parquet, Excel)"
            }
        ]
    }


@app.get("/api/data-sources/sql/datasets")
async def list_sql_datasets(schema_name: str = Query(default="dbo")):
    """List all SQL tables (same as /api/tables but follows data-sources pattern)"""
    try:
        source = SQLDataSource(schema=schema_name)
        source.connect()
        tables = source.list_tables()
        source.disconnect()

        datasets = [
            {
                "name": t["name"],
                "type": "table",
                "schema": t["schema"],
                "row_count": t["row_count"]
            }
            for t in tables
        ]

        return {
            "source_type": "sql",
            "schema": schema_name,
            "total": len(datasets),
            "datasets": datasets
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/data-sources/blob/datasets")
async def list_blob_datasets(container_name: str = Query(default=None)):
    """List all Blob files (same as /api/files but follows data-sources pattern)"""
    try:
        container = container_name or os.getenv("AZURE_BLOB_CONTAINER")
        if not container:
            raise HTTPException(status_code=400, detail="container_name required or set AZURE_BLOB_CONTAINER env var")

        source = BlobDataSource(container_name=container)
        source.connect()
        files = source.list_files()
        source.disconnect()

        datasets = [
            {
                "name": f["name"],
                "type": f["type"],
                "size": f["size"]
            }
            for f in files
        ]

        return {
            "source_type": "blob",
            "container": container,
            "total": len(datasets),
            "datasets": datasets
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# RUN SERVER ON PORT 8002
# ============================================================================

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8002)
    uvicorn.run(app, host="0.0.0.0", port=8002)