"""
Enterprise IQ - Pydantic Models for Consistency API
Data models for Consistency sub-dimension API requests and responses
"""

from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any
from datetime import datetime
from enum import Enum


# ============================================================================
# Enums
# ============================================================================

class AssessmentType(str, Enum):
    AUTOMATED = "automated"
    SEMI_AUTOMATED = "semi_automated"
    MANUAL = "manual"


class TrendDirection(str, Enum):
    UP = "up"
    DOWN = "down"
    STABLE = "stable"


class Severity(str, Enum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class RemediationLane(str, Enum):
    AUTONOMOUS = "autonomous"
    ASSISTED = "assisted"
    ADVISORY = "advisory"
    NOT_REMEDIABLE = "not_remediable"


class RemediationStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    PENDING = "pending"
    APPROVED = "approved"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    DISMISSED = "dismissed"


class Priority(str, Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


# ============================================================================
# Base Models
# ============================================================================

class TableInfo(BaseModel):
    """Basic table information"""
    table_name: str
    schema_name: str = "dbo"
    row_count: int = 0
    column_count: int = 0


class ColumnInfo(BaseModel):
    """Column metadata"""
    column_name: str
    data_type: str
    is_nullable: bool = True
    max_length: Optional[int] = None
    is_primary_key: bool = False
    is_foreign_key: bool = False
    referenced_table: Optional[str] = None
    referenced_column: Optional[str] = None


# ============================================================================
# Consistency Models
# ============================================================================

class ConsistencyCheck(BaseModel):
    """Result of a consistency check"""
    check_type: str  # format, referential, logical
    sub_type: Optional[str] = None  # phone, email, date, etc.
    column: Optional[str] = None
    columns: Optional[List[str]] = None
    score: float
    total_checked: int
    consistent_count: int = 0
    inconsistent_count: int = 0
    remediable: bool = False
    remediation_type: str = "advisory"
    suggested_action: str


class ConsistencyIssue(BaseModel):
    """Consistency issue for remediation"""
    issue_type: str  # format_inconsistency, referential_integrity, logical_inconsistency
    severity: Severity
    column: Optional[str] = None
    columns: Optional[List[str]] = None
    description: str
    affected_records: int
    sample_values: Optional[List[str]] = None
    remediable: bool = False
    remediation_type: str = "advisory"
    suggested_action: str


class ConsistencyScore(BaseModel):
    """Consistency score summary"""
    name: str = "CONSISTENCY"
    score: Optional[int] = None
    score_display: Optional[str] = None
    trend: Optional[float] = None
    trend_direction: Optional[TrendDirection] = None
    assessment_type: AssessmentType = AssessmentType.AUTOMATED
    badge: str = "Automated"


class ConsistencyResponse(BaseModel):
    """Response for consistency calculation"""
    dimension: str = "consistency"
    score: int
    trend: float
    trend_direction: TrendDirection
    assessment_type: AssessmentType = AssessmentType.AUTOMATED
    badge: str = "Automated"
    last_calculated: str
    table_name: str
    row_count: int
    column_count: int
    checks_performed: int
    check_details: List[Dict[str, Any]]
    issues: List[Dict[str, Any]]
    summary: Dict[str, Any]


class ConsistencyScanResult(BaseModel):
    """Result of scanning a single table for consistency"""
    table_name: str
    schema_name: str
    score: Optional[int] = None
    trend: Optional[float] = None
    trend_direction: Optional[str] = None
    checks_performed: int = 0
    issues_count: int = 0
    error: Optional[str] = None


class ConsistencyScanAllResponse(BaseModel):
    """Response for scanning all tables"""
    scanned_at: str
    tables_scanned: int
    average_score: Optional[float] = None
    tables_with_issues: int = 0
    results: List[ConsistencyScanResult]


# ============================================================================
# Remediation Models
# ============================================================================

class RemediationCreate(BaseModel):
    """Request to create a remediation"""
    table_name: str
    schema_name: str = "dbo"
    column_name: Optional[str] = None
    title: str
    description: Optional[str] = None
    issue_type: str
    affected_records: int = 0
    suggested_action: Optional[str] = None
    parameters: Dict[str, Any] = {}
    priority: Priority = Priority.MEDIUM


class RemediationResponse(BaseModel):
    """Remediation task details"""
    remediation_id: str
    project_id: str = "default"
    dataset_id: Optional[str] = None
    table_name: str
    schema_name: str = "dbo"
    column_name: Optional[str] = None
    title: str
    description: Optional[str] = None
    issue_type: str
    remediation_lane: RemediationLane
    affected_records: int
    suggested_action: Optional[str] = None
    parameters: Dict[str, Any] = {}
    status: RemediationStatus
    progress: int = 0
    priority: Priority
    created_at: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    error_message: Optional[str] = None
    records_fixed: int = 0


class RemediationSummary(BaseModel):
    """Summary of remediations by lane"""
    autonomous: Dict[str, Any]
    assisted: Dict[str, Any]
    advisory: Dict[str, Any]
    not_remediable: Dict[str, Any]


class RemediationListResponse(BaseModel):
    """List of remediations with summary"""
    summary: RemediationSummary
    remediations: List[RemediationResponse]


class RemediationProgress(BaseModel):
    """Real-time progress of a remediation"""
    remediation_id: str
    status: RemediationStatus
    progress: int
    affected_records: int
    records_fixed: int
    started_at: Optional[str] = None
    estimated_completion: Optional[str] = None


# ============================================================================
# Health Check
# ============================================================================

class HealthCheck(BaseModel):
    """API health check response"""
    status: str
    database: str
    server_time: Optional[str] = None
    version: str = "1.0.0"
    error: Optional[str] = None
