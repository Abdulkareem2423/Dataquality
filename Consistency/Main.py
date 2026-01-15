"""
Enterprise IQ - Consistency API
FastAPI application for Consistency sub-dimension of Data Quality & Integrity

This API provides endpoints for:
- Consistency analysis (format, referential, logical checks)
- Remediation management for consistency issues
- Full table scanning for consistency
"""

from fastapi import FastAPI, HTTPException, Query, Body
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, List, Dict, Any
from datetime import datetime
import uvicorn

# Import consistency calculator
from consistency_calculator import ConsistencyCalculator

# Import utilities
from database import get_db_connection, get_table_list, test_connection
from remediation_engine import get_remediation_engine

# ============================================================================
# Pydantic Models
# ============================================================================

class ConsistencyScore(BaseModel):
    name: str = "CONSISTENCY"
    score: Optional[int] = None
    score_display: Optional[str] = None
    trend: Optional[float] = None
    trend_direction: Optional[str] = None
    assessment_type: str = "automated"
    badge: str = "Automated"


class TableInfo(BaseModel):
    table_name: str
    schema_name: str
    row_count: int = 0
    column_count: int = 0


class ConsistencyCheck(BaseModel):
    check_type: str
    sub_type: Optional[str] = None
    column: Optional[str] = None
    columns: Optional[List[str]] = None
    score: float
    total_checked: int
    issues_found: int = 0
    remediable: bool = False
    remediation_type: str = "advisory"
    suggested_action: str


class ConsistencyIssue(BaseModel):
    issue_type: str
    severity: str
    column: Optional[str] = None
    columns: Optional[List[str]] = None
    description: str
    affected_records: int
    suggested_action: str


class RemediationCreate(BaseModel):
    table_name: str
    schema_name: str = "dbo"
    column_name: Optional[str] = None
    title: str
    description: Optional[str] = None
    issue_type: str
    affected_records: int = 0
    suggested_action: Optional[str] = None
    parameters: Dict[str, Any] = {}
    priority: str = "medium"


# ============================================================================
# FastAPI Application
# ============================================================================

app = FastAPI(
    title="Enterprise IQ - Consistency API",
    description="""
    API for Consistency sub-dimension of Data Quality & Integrity

    ## Consistency Checks
    - **Format Consistency** - Phone numbers, emails, dates follow consistent patterns
    - **Referential Integrity** - Foreign key relationships are valid
    - **Logical Consistency** - Business rules are satisfied (e.g., end_date > start_date)

    ## Assessment Type: Automated
    All consistency checks are fully automated and do not require manual intervention.

    ## Remediation Lanes
    - Auto (Running) - Autonomous fixes for format standardization
    - Review (Pending) - Human approval needed for data changes
    - Advisory - Recommendations for fixing inconsistencies
    """,
    version="1.0.0"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ============================================================================
# Core Endpoints
# ============================================================================

@app.get("/")
async def root():
    """Root endpoint - API info"""
    return {
        "name": "Enterprise IQ - Consistency API",
        "dimension": "Data Quality & Integrity",
        "sub_dimension": "Consistency",
        "version": "1.0.0",
        "status": "running",
        "assessment_type": "automated",
        "badge": "Automated"
    }


@app.get("/api/health")
async def health_check():
    """Health check for API and database"""
    try:
        status = test_connection()
        return {
            "status": "healthy" if status["status"] == "connected" else "unhealthy",
            "database": status["status"],
            "server_time": status.get("server_time"),
            "version": "1.0.0"
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "database": "disconnected",
            "error": str(e)
        }


@app.get("/api/tables", response_model=List[TableInfo])
async def list_tables(
    schema_name: str = Query(default=None, description="Filter by schema")
):
    """List all available tables in the database"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()

        query = """
        SELECT
            t.TABLE_SCHEMA,
            t.TABLE_NAME,
            (SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS c WHERE c.TABLE_NAME = t.TABLE_NAME) as column_count
        FROM INFORMATION_SCHEMA.TABLES t
        WHERE t.TABLE_TYPE = 'BASE TABLE'
        """
        if schema_name:
            query += f" AND t.TABLE_SCHEMA = '{schema_name}'"
        query += " ORDER BY t.TABLE_SCHEMA, t.TABLE_NAME"

        cursor.execute(query)
        rows = cursor.fetchall()

        tables = []
        for row in rows:
            try:
                cursor.execute(f"SELECT COUNT(*) FROM [{row[0]}].[{row[1]}]")
                row_count = cursor.fetchone()[0]
            except:
                row_count = 0

            tables.append(TableInfo(
                schema_name=row[0],
                table_name=row[1],
                row_count=row_count,
                column_count=row[2]
            ))

        cursor.close()
        conn.close()
        return tables
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# Consistency Endpoints
# ============================================================================

@app.get("/api/consistency/{table_name}")
async def get_consistency(
    table_name: str,
    schema_name: str = Query(default="dbo", description="Schema name")
):
    """
    Get consistency analysis for a specific table

    Returns:
    - Overall consistency score (0-100, capped at 85%)
    - Individual check results (format, referential, logical)
    - Issues found with severity and remediation suggestions
    """
    try:
        calculator = ConsistencyCalculator()
        result = calculator.calculate(table_name, schema_name)
        return result
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/consistency/{table_name}/checks")
async def get_consistency_checks(
    table_name: str,
    schema_name: str = Query(default="dbo"),
    check_type: str = Query(default=None, description="Filter by check type: format, referential, logical")
):
    """
    Get detailed consistency checks for a table

    Check Types:
    - format: Phone, email, date format consistency
    - referential: Foreign key validation
    - logical: Business rule validation
    """
    try:
        calculator = ConsistencyCalculator()
        result = calculator.calculate(table_name, schema_name)

        checks = result.get("check_details", [])

        if check_type:
            checks = [c for c in checks if c.get("check_type") == check_type]

        return {
            "table_name": f"{schema_name}.{table_name}",
            "total_checks": len(checks),
            "checks": checks
        }
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/consistency/{table_name}/issues")
async def get_consistency_issues(
    table_name: str,
    schema_name: str = Query(default="dbo"),
    severity: str = Query(default=None, description="Filter by severity: high, medium, low")
):
    """
    Get consistency issues for a table

    Issues are categorized by severity:
    - high: Critical data integrity problems
    - medium: Significant inconsistencies
    - low: Minor format variations
    """
    try:
        calculator = ConsistencyCalculator()
        result = calculator.calculate(table_name, schema_name)

        issues = result.get("issues", [])

        if severity:
            issues = [i for i in issues if i.get("severity") == severity]

        return {
            "table_name": f"{schema_name}.{table_name}",
            "total_issues": len(issues),
            "issues": issues
        }
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/consistency/{table_name}/score")
async def get_consistency_score(
    table_name: str,
    schema_name: str = Query(default="dbo")
):
    """
    Get just the consistency score for a table

    Score is calculated as weighted average:
    - Format consistency: 40%
    - Referential integrity: 35%
    - Logical consistency: 25%

    Score is capped at 85% to indicate room for improvement.
    """
    try:
        calculator = ConsistencyCalculator()
        result = calculator.calculate(table_name, schema_name)

        return ConsistencyScore(
            score=result.get("score"),
            trend=result.get("trend"),
            trend_direction=result.get("trend_direction")
        )
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# Scan Endpoints
# ============================================================================

@app.get("/api/consistency/scan/all")
async def scan_all_tables():
    """
    Scan all tables in the database for consistency

    Returns consistency scores for every table.
    """
    try:
        tables = get_table_list()
        calculator = ConsistencyCalculator()

        results = []
        for table in tables:
            table_name = table["table_name"]
            schema_name = table["schema_name"]

            try:
                result = calculator.calculate(table_name, schema_name)
                results.append({
                    "table_name": f"{schema_name}.{table_name}",
                    "score": result.get("score"),
                    "trend": result.get("trend"),
                    "trend_direction": result.get("trend_direction"),
                    "checks_performed": result.get("checks_performed", 0),
                    "issues_count": len(result.get("issues", []))
                })
            except Exception as e:
                results.append({
                    "table_name": f"{schema_name}.{table_name}",
                    "error": str(e)
                })

        # Calculate summary
        scores = [r["score"] for r in results if r.get("score") is not None]
        avg_score = sum(scores) / len(scores) if scores else None

        return {
            "scanned_at": datetime.utcnow().isoformat(),
            "tables_scanned": len(results),
            "average_score": round(avg_score, 1) if avg_score else None,
            "tables_with_issues": len([r for r in results if r.get("issues_count", 0) > 0]),
            "results": results
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# Remediation Endpoints
# ============================================================================

@app.get("/api/consistency/remediations")
async def get_consistency_remediations(
    lane: str = Query(default=None, description="Filter by lane: autonomous, assisted, advisory"),
    status: str = Query(default=None, description="Filter by status: running, pending, completed")
):
    """
    Get all consistency-related remediations

    Lanes:
    - autonomous: Auto-fixes (e.g., phone number standardization)
    - assisted: Requires approval (e.g., data corrections)
    - advisory: Recommendations only
    """
    engine = get_remediation_engine()
    all_remediations = engine.get_remediations("default", lane, status, None)

    # Filter for consistency-related issues
    consistency_types = ["format_inconsistency", "referential_integrity", "logical_inconsistency", "phone_format", "email_format", "date_format"]
    consistency_remediations = [
        r for r in all_remediations
        if r.get("issue_type") in consistency_types
    ]

    return {
        "summary": engine.get_remediation_summary("default"),
        "remediations": consistency_remediations
    }


@app.post("/api/consistency/remediations")
async def create_consistency_remediation(remediation: RemediationCreate = Body(...)):
    """
    Create a new consistency remediation task

    Issue Types:
    - format_inconsistency: Inconsistent data formats
    - referential_integrity: Invalid foreign key references
    - logical_inconsistency: Business rule violations
    """
    engine = get_remediation_engine()
    rem_data = remediation.dict()
    rem_data["project_id"] = "default"
    return {
        "message": "Consistency remediation created",
        "remediation": engine.create_remediation(rem_data)
    }


@app.post("/api/consistency/remediations/{remediation_id}/approve")
async def approve_consistency_remediation(
    remediation_id: str,
    approver: str = Query(..., description="Name of the approver")
):
    """Approve a consistency remediation task"""
    engine = get_remediation_engine()
    result = engine.approve_remediation(remediation_id, approver)
    if not result:
        raise HTTPException(status_code=404, detail="Remediation not found")
    if "error" in result:
        raise HTTPException(status_code=400, detail=result["error"])
    return {"message": "Remediation approved", "remediation": result}


@app.post("/api/consistency/remediations/{remediation_id}/pause")
async def pause_consistency_remediation(remediation_id: str):
    """Pause a running consistency remediation"""
    engine = get_remediation_engine()
    result = engine.pause_remediation(remediation_id)
    if not result:
        raise HTTPException(status_code=404, detail="Remediation not found")
    if "error" in result:
        raise HTTPException(status_code=400, detail=result["error"])
    return {"message": "Remediation paused", "remediation": result}


@app.get("/api/consistency/remediations/{remediation_id}/progress")
async def get_consistency_remediation_progress(remediation_id: str):
    """Get real-time progress of a consistency remediation"""
    engine = get_remediation_engine()
    result = engine.get_progress(remediation_id)
    if not result:
        raise HTTPException(status_code=404, detail="Remediation not found")
    return result


@app.delete("/api/consistency/remediations/{remediation_id}")
async def dismiss_consistency_remediation(
    remediation_id: str,
    reason: str = Query(default=None, description="Reason for dismissal")
):
    """Dismiss/cancel a consistency remediation"""
    engine = get_remediation_engine()
    result = engine.dismiss_remediation(remediation_id, reason)
    if not result:
        raise HTTPException(status_code=404, detail="Remediation not found")
    return {"message": "Remediation dismissed", "remediation": result}


# ============================================================================
# Legacy Endpoints (backward compatibility)
# ============================================================================

@app.get("/api/data-quality/consistency/{table_name}")
async def get_consistency_legacy(
    table_name: str,
    schema_name: str = Query(default="dbo")
):
    """Legacy endpoint for consistency - redirects to new endpoint"""
    return await get_consistency(table_name, schema_name)


@app.get("/api/data-quality/{project_id}/sub-dimension/consistency")
async def get_consistency_subdimension(
    project_id: str,
    table_name: str = Query(...),
    schema_name: str = Query(default="dbo")
):
    """Sub-dimension endpoint for consistency"""
    return await get_consistency(table_name, schema_name)


# ============================================================================
# Run Application
# ============================================================================

if __name__ == "__main__":
    print("=" * 70)
    print("  Enterprise IQ - Consistency API")
    print("  Starting server on http://localhost:8001")
    print("  API docs: http://localhost:8001/docs")
    print("=" * 70)
    uvicorn.run(app, host="0.0.0.0", port=8001)
