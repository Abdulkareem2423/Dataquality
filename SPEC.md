<<<<<<< HEAD
# Data Quality Scanner - Specification Document
=======
<<<<<<< HEAD
# Enterprise IQ - Data Quality & Integrity Specification
=======
# Data Quality Scanner - Specification Document
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

## Project Overview

| Attribute | Value |
|-----------|-------|
<<<<<<< HEAD
=======
<<<<<<< HEAD
| **Project Name** | Enterprise IQ - Data Quality & Integrity Module |
| **Version** | 2.0.0 |
| **Platform** | FastAPI (Python 3.9+) |
| **Data Sources** | Azure SQL Database, Azure Blob Storage |
| **Architecture** | Microservices (4 Sub-dimension APIs) |
| **Author** | Shaik Abdul Kareem |
| **Last Updated** | 2026-01-15 |
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
| **Project Name** | Data Quality Scanner for Non-AI Ready Data |
| **Version** | 1.1.0 |
| **Platform** | Azure Functions (Python) |
| **Database** | Azure SQL Database |
| **Trigger Type** | HTTP (GET/POST) |
| **Author** | Shaik Abdul Kareem |
| **Last Updated** | 2026-01-12 |
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

## 1. Purpose & Scope

### 1.1 Objective
<<<<<<< HEAD
=======
<<<<<<< HEAD
Develop a comprehensive Data Quality & Integrity module that performs automated assessment across **6 sub-dimensions** of data quality. The system evaluates data from Azure SQL Database and Azure Blob Storage, providing scores, trends, issues, and remediation recommendations.

### 1.2 Scope
- **In Scope:**
  - Four implemented sub-dimensions: Completeness, Consistency, Timeliness, Validity
  - Full table/file scanning for Azure SQL and Azure Blob Storage
  - Automated quality checks with scoring algorithms
  - Trend calculation using score history tracking
  - Issue identification with severity classification
  - Four remediation lanes: Autonomous, Assisted, Advisory, Not Remediable
  - Assessment type badges: Automated (🤖), Semi-Automated (🤝)
  - RESTful API endpoints for each sub-dimension
  - Remediation task management

- **Out of Scope:**
  - Real-time streaming data validation
  - Automated data correction (assessment only)
  - Cross-database consistency checks
  - Machine learning-based anomaly detection
  - Uniqueness and Accuracy sub-dimensions (planned for future)
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
Develop an Azure Function that performs automated data quality assessment on raw (non-AI ready) data stored in Azure SQL Database. The function evaluates data across **6 standard dimensions of data quality** and returns scores, issues, and actionable insights.

### 1.2 Scope
- **In Scope:**
  - Full table scan of specified Azure SQL tables
  - Automated quality checks for all 6 dimensions
  - JSON-based reporting with scores and issue details
  - Configurable validation rules
  - Example problem records identification

- **Out of Scope:**
  - Real-time streaming data validation
  - Data correction/remediation (read-only assessment)
  - Cross-database consistency checks
  - Machine learning-based anomaly detection
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

## 2. Data Quality Dimensions

<<<<<<< HEAD
=======
<<<<<<< HEAD
### 2.1 Dimension Status

| # | Dimension | Status | Assessment Type | Port | Implementation |
|---|-----------|--------|-----------------|------|----------------|
| 1 | **Completeness** | ✅ Implemented | 🤖 Automated | 8000 | FastAPI |
| 2 | **Consistency** | ✅ Implemented | 🤖 Automated | 8001 | FastAPI |
| 3 | **Timeliness** | ✅ Implemented | 🤖/🤝 Semi-Auto | 8004 | FastAPI |
| 4 | **Validity** | ✅ Implemented | 🤖/🤝 Semi-Auto | 8002 | FastAPI |
| 5 | **Uniqueness** | 🔄 Planned | 🤝 Semi-Auto | - | - |
| 6 | **Accuracy** | 🔄 Planned | 📋 Manual | - | - |

### 2.2 Dimension Definitions

| Dimension | Definition | Auto-Detection |
|-----------|------------|----------------|
| **Completeness** | All required data fields are populated | Yes (NULL/empty checks) |
| **Consistency** | Data is uniform with no format conflicts | Yes (format standardization) |
| **Timeliness** | Data is fresh and up-to-date | Yes (timestamp analysis) |
| **Validity** | Data conforms to expected formats/rules | Yes (email, phone, ranges) |
| **Uniqueness** | No duplicate records exist | Yes (primary key analysis) |
| **Accuracy** | Data correctly represents real-world values | Manual audit required |

### 2.3 Data Source Support Summary

| Dimension | Azure SQL | Azure Blob | Notes |
|-----------|-----------|------------|-------|
| **Completeness** | ✅ | ❌ | SQL only - requires INFORMATION_SCHEMA for metadata |
| **Consistency** | ✅ | ❌ | SQL only - requires FK relationships and logical constraints |
| **Timeliness** | ✅ | ✅ | Both - supports CSV, JSON, Parquet, Excel files |
| **Validity** | ✅ | ✅ | Both - supports CSV, JSON, Parquet, Excel files |

**Rationale:**
- **Completeness & Consistency**: Require database metadata (INFORMATION_SCHEMA, foreign keys) that's not available in flat files
- **Timeliness & Validity**: Can work with both structured (SQL) and semi-structured (Blob) data sources

### 2.4 Dimension Details

#### 2.4.1 Completeness ✅
**Purpose:** Ensure all required data is present

**Assessment Type:** 🤖 **Automated** - No configuration required

**Data Sources:** Azure SQL Database only

**Automated Checks:**
- NULL value detection per column
- Empty string detection (treated as NULL for string columns)
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
### 2.1 Dimension Definitions

| # | Dimension | Definition | Auto-Detection |
|---|-----------|------------|----------------|
| 1 | **Accuracy** | Data correctly represents real-world values | Yes (date ranges, logical constraints) |
| 2 | **Completeness** | All required data fields are populated | Yes (NULL/empty checks) |
| 3 | **Consistency** | Data is uniform with no conflicts | Yes (format standardization) |
| 4 | **Validity** | Data conforms to expected formats/rules | Yes (email, phone, ranges) |
| 5 | **Timeliness** | Data is fresh and up-to-date | Yes (timestamp analysis) |
| 6 | **Uniqueness** | No duplicate records exist | Yes (primary key analysis) |

### 2.2 Dimension Details

#### 2.2.1 Accuracy
**Purpose:** Verify data correctly reflects real-world entities

**Automated Checks:**
- Birth dates not in the future
- Birth dates within reasonable range (not > 150 years ago)
- Created/registered dates not in the future
- Custom business rule validation

**Score Calculation:**
```
Accuracy Score = (Rows Passing All Rules / Total Rows) × 100
```

#### 2.2.2 Completeness
**Purpose:** Ensure all required data is present

**Automated Checks:**
- NULL value detection per column
- Empty string detection (configurable, treated as NULL)
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
- Per-column and overall completeness percentage
- Auto-weighted scoring prioritizing NOT NULL columns

**Score Calculation:**
```
<<<<<<< HEAD
Column Completeness = (Non-NULL Values / Total Rows) × 100
=======
<<<<<<< HEAD
Column Completeness = ((Total Rows - Null Count) / Total Rows) × 100

=======
Column Completeness = (Non-NULL Values / Total Rows) × 100
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
Overall Completeness = Weighted Average(All Scored Columns)
  - NOT NULL columns: 2x weight (critical fields)
  - Nullable columns: 1x weight (optional fields)
```

<<<<<<< HEAD
=======
<<<<<<< HEAD
**Issue Classification:**
- **Threshold**: < 95% completeness triggers issue flag
- **Severity**: High (< 70%), Medium (70-95%)
- **Remediation Lanes**:
  - String nulls → **Autonomous** (can auto-apply "Unknown" default)
  - Numeric nulls → **Assisted** (requires business review)
  - Date nulls → **Advisory** (recommendations)
  - NOT NULL violations → **Not Remediable** (requires schema change)

**Trend Calculation:** Compares current score to previous measurement using score history

#### 2.4.2 Consistency ✅
**Purpose:** Ensure data uniformity across records

**Assessment Type:** 🤖 **Automated** - No configuration required

**Data Sources:** Azure SQL Database only

**Three Check Types (Weighted Average):**

1. **Format Consistency (40% weight)**
   - Phone numbers: Detects format variations (E.164, `(XXX)`, `XXX-XXX-XXXX`)
   - Email: Validates `LIKE '%@%.%'` pattern
   - Score: `(Dominant Format Count / Total) × 100`

2. **Referential Integrity (35% weight)**
   - Identifies foreign key relationships from `INFORMATION_SCHEMA`
   - Performs `LEFT JOIN` to referenced tables
   - Counts orphaned records (FK values not in referenced table)
   - Score: `((Total - Orphaned) / Total) × 100`

3. **Logical Consistency (25% weight)**
   - Validates business rules (e.g., `end_date >= start_date`)
   - Counts logical violations
   - Score: `((Total - Violations) / Total) × 100`

**Score Calculation:**
```
Overall = (Format × 0.40) + (Referential × 0.35) + (Logical × 0.25)
Maximum Score Cap: 85%
```

**Remediation Lanes:**
- Format issues → **Autonomous** (can standardize formats)
- Referential issues → **Assisted** (needs human review)
- Logical issues → **Advisory** (<10% violations) or **Not Remediable** (>10% violations)

**Trend Calculation:** Compares current score to previous measurement using score history

#### 2.4.3 Timeliness ✅
**Purpose:** Measure data freshness, update frequency compliance, and processing lag

**Assessment Type:** 🤖 **Automated** / 🤝 **Semi-Auto** (depending on SLA configuration)

**Data Sources:** Azure SQL Database, Azure Blob Storage (CSV, JSON, Parquet, Excel)

**Three Check Types:**

1. **Data Freshness**
   - Identifies timestamp columns (prefers "updated", "modified", "changed" columns)
   - Calculates: `DATEDIFF(HOUR, MAX(update_column), GETUTCDATE())`
   - **Scoring Thresholds**:
     - ≤ 24 hours: 100%
     - ≤ 48 hours: 80%
     - ≤ 72 hours: 60%
     - ≤ 168 hours (7 days): 40%
     - > 168 hours: 20%

2. **Update Frequency**
   - Counts records updated within SLA threshold (default: 168 hours)
   - Score: `(Fresh Records / Total Records) × 100`

3. **Processing Lag**
   - Calculates time difference between event occurrence and record creation
   - Score: Based on average lag (e.g., < 1 hour = 100%)

**Score Calculation:**
```
Overall = Average of all applicable check scores
```

**Remediation Lanes:**
- Very stale data (score < 30) → **Autonomous** (auto-archive)
- Update frequency issues → **Assisted** (needs approval for refresh)
- Processing lag → **Not Remediable** (requires pipeline optimization)
- Data freshness → **Advisory** (recommendations)

**Trend Calculation:** Compares current score to previous measurement using score history

#### 2.4.4 Validity ✅
**Purpose:** Validate data against defined patterns, ranges, and enumeration rules

**Assessment Type:** 🤖 **Automated** (no custom rules) / 🤝 **Semi-Auto** (with custom rules)

**Data Sources:** Azure SQL Database, Azure Blob Storage (CSV, JSON, Parquet, Excel)

**Four Check Types:**

1. **Data Type Validity**
   - Detects string columns with numeric semantics (amount, price, quantity)
   - Samples 1000 values and validates numeric conversion
   - Score: `(Valid Numeric Values / Total) × 100`

2. **Pattern Validity**
   - Auto-detects patterns by column name keywords:
     - **Email**: `^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$`
     - **Phone E.164**: `^\+[1-9]\d{1,14}$`
     - **ZIP Code**: `^\d{5}(-\d{4})?$`
     - **SSN, URL, UUID, Credit Card**: Pattern-specific regex
   - Samples 1000 values, validates with regex matching
   - Score: `(Valid Pattern Matches / Total) × 100`

3. **Range Validity**
   - Auto-detects numeric ranges by column keywords:
     - Age: (0, 150)
     - Percentage: (0, 100)
     - Quantity: (0, 1,000,000)
     - Price/Amount/Cost: (0, 10,000,000)
   - Counts out-of-range violations
   - Score: `((Total - Violations) / Total) × 100`

4. **Enumeration Validity**
   - Auto-detects enum columns by keywords:
     - Status: ['active', 'inactive', 'pending', ...]
     - Gender: ['male', 'female', 'other', ...]
     - Priority: ['low', 'medium', 'high', ...]
   - Counts invalid enum values
   - Score: `((Total - Invalid) / Total) × 100`

**Score Calculation:**
```
Overall = Average of all check scores
```

**Issue Classification:**
- **Threshold**: < 95% score flagged
- **Severity**: High (< 70%), Medium (70-95%)
- **Remediation Lanes**:
  - Simple pattern fixes (email/phone, score ≥ 80) → **Autonomous**
  - Complex pattern/range violations → **Assisted**
  - Data type mismatches → **Advisory**
  - Severe enum violations (< 50%) → **Not Remediable**

**Custom Rules:** Supports custom patterns, ranges, and enums via API endpoints

**Trend Calculation:** Compares current score to previous measurement using score history

#### 2.4.5 Uniqueness 🔄 (Planned)

**Purpose:** Identify duplicate records

**Status:** Planned for future implementation

**Assessment Type:** 🤝 **Semi-Automated** - Detects duplicates but needs approval before merge

**Planned Features:**
- Primary key duplicate detection
- Fuzzy duplicate detection using fuzzy matching
- Duplicate candidate grouping for review
- Merge approval workflow

#### 2.4.6 Accuracy 🔄 (Planned)

**Purpose:** Verify data correctly reflects real-world entities

**Status:** Planned for future implementation

**Assessment Type:** 📋 **Manual-Dependent** - Cannot be automated, requires human validation

**Planned Features:**
- Audit request framework
- Sample size calculation (statistical sampling)
- Audit tracking and expiry
- Business user verification workflow

---

## 2.5 Scoring Methodology

### 2.5.1 Score Capping
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
**Rationale:** NOT NULL columns are business-critical and should have higher weight in the overall completeness score.

#### 2.2.3 Consistency
**Purpose:** Ensure data uniformity across records

**Automated Checks:**
- Leading/trailing whitespace in categorical fields
- Format variations in status/type/category columns
- Multiple consecutive spaces
- Mixed case in categorical fields (status, type, category, etc.)
- Empty strings in non-nullable fields
- Custom consistency rules

**Score Calculation:**
```
Consistency Score = (Rows Without Format Issues / Total Rows) × 100
Maximum Score Cap: 85%
```

**Score Capping:** Consistency scores are capped at 85% maximum to maintain realistic expectations and allow room for continuous improvement.

#### 2.2.4 Validity
**Purpose:** Verify data conforms to expected formats

**Automated Checks:**
| Field Pattern | Validation Rule |
|---------------|-----------------|
| `*email*` | Contains @ and domain, no spaces |
| `*phone*`, `*mobile*`, `*tel*` | No letters allowed |
| `*age*` | Between 0 and 150 |
| `*percent*`, `*pct*` | Between 0 and 100 |
| `*zip*`, `*postal*` | 5 digits or 5+4 format |
| `*url*`, `*website*`, `*link*` | Starts with http:// or https:// |
| `*amount*`, `*price*`, `*qty*` | Non-negative values |

**Score Calculation:**
```
Validity Score = Average(Pass Rate for Each Rule)
```

#### 2.2.5 Timeliness
**Purpose:** Measure data freshness

**Automated Checks:**
- Auto-detect timestamp columns (LastUpdated, CreatedAt, etc.)
- Calculate hours since latest update
- Count stale records (older than threshold)
- Graduated scoring system for partial credit on recently stale data

**Score Calculation (Graduated Scoring):**
```
Timeliness uses a graduated scoring system based on data age:
- Within freshness_hours: 100% score
- 1-2x freshness_hours: 75% score (partially stale)
- 2-3x freshness_hours: 50% score (moderately stale)
- 3-4x freshness_hours: 25% score (very stale)
- >4x freshness_hours: 0% score (extremely stale)

Weighted Average = SUM(Score per Row) / Total Rows
Maximum Score Cap: 85%
```

**Rationale:** Graduated scoring provides partial credit for recently stale data rather than binary pass/fail, giving a more nuanced view of data freshness. The 85% cap ensures realistic expectations.

#### 2.2.6 Uniqueness
**Purpose:** Identify duplicate records

**Automated Checks:**
- Primary key duplicate detection
- Count of extra duplicate rows
- Identification of duplicate key values

**Score Calculation:**
```
Uniqueness Score = ((Total Rows - Duplicate Extra Rows) / Total Rows) × 100
Maximum Score Cap: 85%
```

**Score Capping:** Uniqueness scores are capped at 85% maximum to account for edge cases and maintain realistic quality expectations.

---

## 2.3 Scoring Methodology

### 2.3.1 Score Capping
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
To maintain realistic quality expectations and allow room for continuous improvement, certain dimensions have maximum score caps:

| Dimension | Maximum Cap | Rationale |
|-----------|-------------|-----------|
| **Consistency** | 85% | Format standardization issues are common in raw data; 85% allows for realistic tolerance |
<<<<<<< HEAD
=======
<<<<<<< HEAD

**Note:** Scores are calculated first, then capped. If a calculated score exceeds 85%, it is reduced to 85%.

### 2.5.2 Weighted Scoring
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
| **Uniqueness** | 85% | Edge cases and data migration scenarios may introduce minimal duplicates |
| **Timeliness** | 85% | Data freshness requirements vary; 85% accounts for acceptable delays |

**Note:** Scores are calculated first, then capped. If a calculated score exceeds 85%, it is reduced to 85%.

### 2.3.2 Weighted Scoring
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
**Completeness** uses auto-weighted scoring:
- **NOT NULL columns** receive **2x weight** (business-critical fields)
- **Nullable columns** receive **1x weight** (optional fields)

This ensures that missing data in critical fields has a greater impact on the overall completeness score.

<<<<<<< HEAD
=======
<<<<<<< HEAD
**Consistency** uses weighted average across check types:
- Format Consistency: 40% weight
- Referential Integrity: 35% weight
- Logical Consistency: 25% weight

### 2.5.3 Score History & Trend Calculation
All dimensions implement score history tracking:
- **Storage**: In-memory dictionary (production should use database)
- **Retention**: Last 30 measurements per dataset
- **Trend Formula**: `Trend = Current Score - Previous Score`
- **Trend Direction**: Up (improving), Down (declining), Stable (no change)

### 2.5.4 Assessment Type Badges
Each dimension displays an assessment type badge:
- 🤖 **Automated**: No configuration required, fully automated checks
- 🤝 **Semi-Automated**: Requires custom rules or human approval
- 📋 **Manual-Dependent**: Requires human validation (Accuracy only)

### 2.5.5 Remediation Lanes
All dimensions classify issues into four remediation lanes:
- **Autonomous**: System can safely apply fixes automatically
- **Assisted**: AI recommends changes, humans confirm before write-back
- **Advisory**: Recommendations for investigation
- **Not Remediable**: Requires human validation against real-world truth
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
### 2.3.3 Graduated Scoring
**Timeliness** uses graduated scoring instead of binary pass/fail:
- Provides partial credit for recently stale data
- More nuanced assessment of data freshness
- Prevents harsh penalties for minor delays
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

## 3. Technical Architecture

### 3.1 System Architecture

```
┌─────────────────┐     HTTP Request      ┌──────────────────────┐
<<<<<<< HEAD
=======
<<<<<<< HEAD
│   Client/UI     │ ───────────────────► │   FastAPI App        │
│   Dashboard     │                       │   (Python 3.9+)      │
└─────────────────┘                       └──────────┬───────────┘
                                                     │
                                    ┌────────────────┼────────────────┐
                                    │                │                │
                                    ▼                ▼                ▼
                          ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
                          │ Completeness │  │ Consistency  │  │  Timeliness  │
                          │   API:8000   │  │   API:8001   │  │   API:8004   │
                          └──────┬───────┘  └──────┬───────┘  └──────┬───────┘
                                 │                 │                 │
                                 └─────────────────┼─────────────────┘
                                                   │
                          ┌────────────────────────┼────────────────────────┐
                          │                        │                        │
                          ▼                        ▼                        ▼
                  ┌──────────────┐        ┌──────────────┐        ┌──────────────┐
                  │ Azure SQL    │        │ Azure Blob   │        │  Validity    │
                  │  Database    │        │  Storage     │        │  API:8002    │
                  └──────────────┘        └──────────────┘        └──────────────┘
```

### 3.2 Component Structure

```
Data-Analysis-and-Insights/
├── Completeness/
│   ├── Main.py                 # Completeness API (Port 8000)
│   ├── requirements.txt        # Dependencies
│   └── .env                    # Environment variables
├── Consistency/
│   ├── Main.py                 # Consistency API (Port 8001)
│   ├── consistency_calculator.py
│   ├── database.py
│   ├── remediation_engine.py
│   ├── requirements.txt
│   └── .env
├── Timeliness/
│   ├── Main.py                 # Timeliness API (Port 8004)
│   ├── requirements.txt
│   └── .env
└── Validity/
    ├── Main.py                 # Validity API (Port 8002)
    ├── requirements.txt
    └── .env
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
│   Client/API    │ ───────────────────► │   Azure Function     │
│   Consumer      │                       │   (Python 3.9+)      │
└─────────────────┘                       └──────────┬───────────┘
                                                     │
                                                     │ pyodbc
                                                     ▼
                                          ┌──────────────────────┐
                                          │   Azure SQL          │
                                          │   Database           │
                                          │   (Raw Data Tables)  │
                                          └──────────────────────┘
```

### 3.2 Component Diagram

```
Azure Function App
├── Main.py                 # Core function logic
│   ├── Security Helpers    # SQL injection prevention
│   ├── DB Connection       # pyodbc connection management
│   ├── Metadata Helpers    # Column/PK detection
│   ├── Dimension Checks    # 6 quality dimension functions
│   ├── Config Loader       # Environment/request config
│   └── HTTP Entrypoint     # main() function
├── function.json           # Trigger configuration
├── host.json              # Host settings
├── requirements.txt       # Python dependencies
└── local.settings.json    # Local environment variables
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
```

### 3.3 Technology Stack

| Component | Technology | Version |
|-----------|------------|---------|
<<<<<<< HEAD
=======
<<<<<<< HEAD
| Framework | FastAPI | Latest |
| Language | Python | 3.9+ |
| Database Driver | pyodbc | Latest |
| Blob Storage | azure-storage-blob | Latest |
| Database | Azure SQL Database | - |
| ODBC Driver | ODBC Driver 18 for SQL Server | 18.x |
| ASGI Server | Uvicorn | Latest |
| Security | slowapi (Rate Limiting) | Latest |
| Environment | python-dotenv | Latest |
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
| Runtime | Azure Functions | v4 |
| Language | Python | 3.9+ |
| Database Driver | pyodbc | Latest |
| Database | Azure SQL Database | - |
| ODBC Driver | ODBC Driver 18 for SQL Server | 18.x |
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

## 4. API Specification

<<<<<<< HEAD
=======
<<<<<<< HEAD
### 4.1 API Endpoints Overview

Each sub-dimension has its own FastAPI application with standardized endpoints:

#### Completeness API (Port 8000)
- `GET /` - Root health check
- `GET /api/health` - Database connectivity check
- `GET /api/tables` - List all tables
- `GET /api/data-quality/overview` - Dashboard overview
- `GET /api/data-quality/completeness/{table_name}` - Get completeness score
- `GET /api/data-quality/completeness/{table_name}/columns` - Column breakdown
- `GET /api/data-quality/completeness/{table_name}/issues` - Issues list
- `GET /api/data-quality/scan` - Scan single table
- `GET /api/data-quality/scan/all` - Scan all tables
- `POST /api/data-quality/completeness/{table_name}/remediate` - Create remediation

#### Consistency API (Port 8001)
- `GET /` - Root endpoint
- `GET /api/health` - Health check
- `GET /api/tables` - List all tables
- `GET /api/consistency/{table_name}` - Get consistency score
- `GET /api/consistency/{table_name}/checks` - Detailed checks
- `GET /api/consistency/{table_name}/issues` - Issues list
- `GET /api/consistency/{table_name}/score` - Get score only
- `GET /api/consistency/scan/all` - Scan all tables
- `GET /api/consistency/remediations` - Get remediations
- `POST /api/consistency/remediations` - Create remediation
- `POST /api/consistency/remediations/{remediation_id}/approve` - Approve remediation
- `POST /api/consistency/remediations/{remediation_id}/pause` - Pause remediation
- `GET /api/consistency/remediations/{remediation_id}/progress` - Get progress
- `DELETE /api/consistency/remediations/{remediation_id}` - Delete remediation

#### Timeliness API (Port 8004)
- `GET /` - Root endpoint
- `GET /api/health` - Health check
- `GET /api/tables` - List SQL tables
- `GET /api/files` - List Blob files
- `GET /api/data-quality/timeliness/{dataset_name}` - Get timeliness score
- `GET /api/data-quality/timeliness/{dataset_name}/history` - Get score history
- `GET /api/data-quality/timeliness/scan-all` - Scan all datasets
- `GET /api/remediations` - Get all remediations
- `GET /api/remediations/action-plan` - Get action plan
- `GET /api/remediations/{dataset_name}` - Get remediations for dataset
- `GET /api/remediations/summary` - Get remediation summary by lane
- `POST /api/remediations/generate-from-scan` - Generate remediations from scan
- `PUT /api/remediations/{remediation_id}` - Update remediation
- `PUT /api/remediations/bulk-update` - Bulk update remediations

#### Validity API (Port 8002)
- `GET /api/health` - Health check
- `GET /api/tables` - List SQL tables
- `GET /api/files` - List Blob files
- `GET /api/data-quality/validity/{dataset_name}` - Get validity score
- `GET /api/data-quality/validity/{dataset_name}/checks` - Detailed checks
- `GET /api/data-quality/validity/{dataset_name}/issues` - Issues list
- `GET /api/data-quality/validity/scan-all/sql` - Scan all SQL tables
- `GET /api/data-quality/validity/scan-all/blob` - Scan all Blob files
- `POST /api/data-quality/validity/custom-pattern` - Add custom pattern
- `POST /api/data-quality/validity/custom-range` - Add custom range
- `POST /api/data-quality/validity/custom-enum` - Add custom enum
- `GET /api/data-quality/validity/custom-rules` - List all custom rules
- `DELETE /api/data-quality/validity/custom-rules/{column_name}` - Delete custom rules
- `POST /api/data-quality/validity/{dataset_name}/remediate` - Create remediation
- `GET /api/data-sources` - List available data source types
- `GET /api/data-sources/sql/datasets` - List SQL datasets
- `GET /api/data-sources/blob/datasets` - List Blob datasets

### 4.2 Standard Response Schema

All dimensions return a consistent response format:

```json
{
  "dimension": "completeness|consistency|timeliness|validity",
  "score": 92,
  "trend": 2.1,
  "trend_direction": "up|down|stable",
  "assessment_type": "automated|semi_automated",
  "badge": "🤖 Automated|🤝 Semi-Auto",
  "table_name": "CustomerData",
  "schema_name": "dbo",
  "row_count": 50000,
  "column_count": 25,
  "issues": [
    {
      "column": "Email",
      "issue_type": "null_values",
      "severity": "medium",
      "null_count": 1100,
      "completeness": 97.8,
      "remediation_type": "autonomous",
      "suggested_action": "Apply 'Unknown' to 1100 null fields"
    }
  ],
  "last_calculated": "2026-01-15T10:30:00Z"
}
```

**Completeness Response Example:**
```json
{
  "dimension": "completeness",
  "score": 92,
  "trend": 2.1,
  "trend_direction": "up",
  "assessment_type": "automated",
  "badge": "🤖 Automated",
  "column_details": [
    {
      "column": "Name",
      "completeness": 100.0,
      "null_count": 0,
      "total_count": 50000,
      "data_type": "nvarchar",
      "is_nullable": false
    }
  ],
  "issues": [...]
}
```

**Consistency Response Example:**
```json
{
  "dimension": "consistency",
  "score": 87,
  "trend": -1.3,
  "trend_direction": "down",
  "assessment_type": "automated",
  "badge": "🤖 Automated",
  "check_details": [
    {
      "check_type": "format",
      "sub_type": "phone_format",
      "column": "Phone",
      "score": 85.2,
      "issues_found": 148,
      "remediation_type": "autonomous"
    }
  ],
  "issues": [...]
}
```

**Timeliness Response Example:**
```json
{
  "dimension": "timeliness",
  "score": 83,
  "trend": 1.2,
  "trend_direction": "up",
  "assessment_type": "semi_automated",
  "badge": "🤝 Semi-Auto",
  "sub_dimension_scores": {
    "data_freshness": 100,
    "update_frequency": 75,
    "processing_lag": 74
  },
  "issues": [...]
}
```

**Validity Response Example:**
```json
{
  "dimension": "VALIDITY",
  "score": 78.5,
  "trend": -1.4,
  "trend_direction": "down",
  "assessment_type": "semi_automated",
  "badge": "🤝 Semi-Auto",
  "check_details": [
    {
      "column": "Email",
      "check_type": "pattern_validity",
      "score": 95.2,
      "valid_count": 47600,
      "invalid_count": 2400,
      "pattern_type": "email"
    }
  ],
  "issues": [...]
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
### 4.1 Endpoint

```
GET/POST /api/data-quality/scan
```

### 4.2 Query Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `details` | boolean | `false` | Include example problem keys in response |
| `max_examples` | integer | `200` | Maximum examples per check (max: 1000) |

### 4.3 Request Body (Optional, if ALLOW_REQUEST_CONFIG=true)

```json
{
  "table": "CustomerData",
  "schema": "dbo",
  "primary_key": ["CustomerID"],
  "required_columns": ["Name", "Email", "Phone"],
  "treat_empty_as_null": true,
  "timeliness": {
    "timestamp_column": "LastUpdated",
    "freshness_hours": 24
  },
  "validity_rules": [
    {
      "name": "custom_status_check",
      "fail_predicate": "([Status] NOT IN ('Active', 'Inactive', 'Pending'))",
      "description": "Status must be Active, Inactive, or Pending"
    }
  ],
  "accuracy_rules": [],
  "consistency_rules": []
}
```

### 4.4 Response Schema

```json
{
  "run": {
    "started_at_utc": "2026-01-06T10:30:00.000000+00:00",
    "finished_at_utc": "2026-01-06T10:30:05.123456+00:00",
    "table": "dbo.CustomerData",
    "row_count": 50000,
    "column_count": 25,
    "primary_key": ["CustomerID"],
    "include_examples": true,
    "max_examples": 200
  },
  "dimensions": {
    "accuracy": {
      "method": "auto|manual",
      "score_pct": 99.5,
      "rules": [
        {
          "name": "BirthDate_not_future",
          "description": "BirthDate should not be in the future",
          "fail_count": 25,
          "pass_pct": 99.95,
          "example_problem_keys": [1001, 1045, 2033]
        }
      ]
    },
    "completeness": {
      "method": "auto",
      "score_pct": 97.8,
      "scoring_method": "weighted",
      "scored_columns": ["Name", "Email", "Phone"],
      "treat_empty_as_null": true,
      "per_column": {
        "Name": {
          "missing_count": 0,
          "present_count": 50000,
          "present_pct": 100.0
        },
        "Email": {
          "missing_count": 1100,
          "present_count": 48900,
          "present_pct": 97.8
        }
      },
      "example_problem_keys": [5001, 5023, 5044]
    },
    "consistency": {
      "method": "auto",
      "score_pct": 85.0,
      "rules": [...]
    },
    "validity": {
      "method": "auto",
      "score_pct": 98.5,
      "rules": [...]
    },
    "timeliness": {
      "method": "auto",
      "timestamp_column": "LastUpdated",
      "freshness_hours": 24,
      "scoring_method": "graduated",
      "score_pct": 85.0,
      "min_timestamp": "2025-12-01T00:00:00",
      "max_timestamp": "2026-01-06T08:30:00",
      "hours_since_latest": 2.0,
      "stale_count": 2500,
      "example_problem_keys": [101, 102, 103]
    },
    "uniqueness": {
      "method": "auto",
      "score_pct": 85.0,
      "primary_key_columns": ["CustomerID"],
      "duplicate_extra_rows": 0,
      "duplicate_key_examples": null
    }
  },
  "overall": {
    "score_pct": 87.0,
    "note": "Overall score is the average of all available (non-null) dimension scores. Some dimensions (Consistency, Uniqueness, Timeliness) are capped at 85% maximum for realistic quality expectations."
  }
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
}
```

### 4.5 HTTP Status Codes

| Code | Description |
|------|-------------|
| 200 | Success - Quality report generated |
| 400 | Bad Request - Invalid configuration or parameters |
| 404 | Not Found - Table/schema does not exist |
| 500 | Internal Server Error - Database or execution error |

---

## 5. Configuration

### 5.1 Environment Variables

<<<<<<< HEAD
=======
<<<<<<< HEAD
Each sub-dimension API uses a `.env` file for configuration:

#### Common Variables (All APIs)
| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SQL_CONNECTION_STRING` | Yes | - | Azure SQL connection string |
| `DQ_SCHEMA` | No | `dbo` | Database schema |

#### Timeliness & Validity Specific
| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `AZURE_BLOB_CONNECTION_STRING` | Yes (for Blob) | - | Azure Blob Storage connection string |
| `AZURE_BLOB_CONTAINER` | Yes (for Blob) | - | Blob container name |
| `DQ_FRESHNESS_HOURS` | No | `168` | Timeliness threshold in hours |

#### Production Features (Optional)
| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `API_KEYS` | No | - | Comma-separated API keys for authentication |
| `ALLOWED_ORIGINS` | No | `*` | CORS allowed origins |
| `DB_POOL_SIZE` | No | `5` | Database connection pool size |
| `DB_MAX_POOL_SIZE` | No | `10` | Maximum pool size |
| `BLOB_CACHE_SIZE` | No | `10` | Max number of files to cache |
| `BLOB_CACHE_MB` | No | `500` | Max cache size in MB |

### 5.2 Connection String Format

**Azure SQL:**
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SQL_CONNECTION_STRING` | Yes | - | Azure SQL connection string |
| `DQ_TABLE` | Yes | - | Target table name |
| `DQ_SCHEMA` | No | `dbo` | Database schema |
| `DQ_PRIMARY_KEY` | No | Auto-detect | Comma-separated PK columns |
| `DQ_FRESHNESS_HOURS` | No | - | Timeliness threshold in hours |
| `DQ_CONFIG_JSON` | No | - | Full JSON configuration |
| `ALLOW_REQUEST_CONFIG` | No | `false` | Allow config via request body |

### 5.2 Connection String Format

<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
```
Driver={ODBC Driver 18 for SQL Server};
Server=tcp:<server>.database.windows.net,1433;
Database=<database>;
Uid=<username>;
Pwd=<password>;
Encrypt=yes;
TrustServerCertificate=no;
Connection Timeout=30;
```

<<<<<<< HEAD
=======
<<<<<<< HEAD
**Azure Blob Storage:**
```
DefaultEndpointsProtocol=https;
AccountName=<account_name>;
AccountKey=<account_key>;
EndpointSuffix=core.windows.net
```

### 5.3 Configuration Files

Each sub-dimension has its own `.env` file:
- `Completeness/.env`
- `Consistency/.env`
- `Timeliness/.env`
- `Validity/.env`

---

## 6. Data Source Requirements

### 6.1 Azure SQL Database

**Required Permissions:**
```sql
-- Minimum permissions for the API database user
GRANT SELECT ON SCHEMA::dbo TO [api_user];
GRANT VIEW DEFINITION ON SCHEMA::dbo TO [api_user];
```

**Supported Data Types:**
- All standard SQL Server data types
- Timestamp columns: `datetime`, `datetime2`, `date`, `timestamp`
- String columns: `varchar`, `nvarchar`, `char`, `nchar`, `text`
- Numeric columns: `int`, `bigint`, `decimal`, `numeric`, `float`, `money`

### 6.2 Azure Blob Storage

**Supported File Formats:**
- CSV (`.csv`)
- JSON (`.json`)
- Parquet (`.parquet`)
- Excel (`.xlsx`)

**Storage Requirements:**
- Read access to blob container
- Connection string with account key or SAS token

### 6.3 Score History Storage (Future Enhancement)

**Recommended Table Structure:**
```sql
CREATE TABLE dimension_score_history (
    history_id UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    dimension NVARCHAR(50) NOT NULL,
    dataset_name NVARCHAR(255) NOT NULL,
    source_type NVARCHAR(20) NOT NULL,  -- 'sql' or 'blob'
    score DECIMAL(5,2) NOT NULL,
    trend DECIMAL(5,2),
    recorded_at DATETIME2 DEFAULT GETUTCDATE(),
    details NVARCHAR(MAX)  -- JSON with detailed breakdowns
);

CREATE INDEX IX_ScoreHistory_Dimension ON dimension_score_history(dimension, dataset_name, recorded_at DESC);
```

**Note:** Currently, score history is stored in-memory. Production deployments should use persistent database storage.

=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
### 5.3 Configuration Precedence

1. `DQ_CONFIG_JSON` environment variable (highest priority)
2. Request body JSON (if `ALLOW_REQUEST_CONFIG=true`)
3. Individual environment variables (`DQ_TABLE`, `DQ_SCHEMA`, etc.)

---

## 6. Database Requirements

### 6.1 Required Permissions

```sql
-- Minimum permissions for the function's database user
GRANT SELECT ON SCHEMA::dbo TO [function_user];
GRANT VIEW DEFINITION ON SCHEMA::dbo TO [function_user];
```

### 6.2 Supporting Views (Optional - For Reporting)

The following view can be created to store historical quality check results:

```sql
CREATE VIEW VW_DQ_Latest_Run AS
SELECT
    dimension,
    table_name,
    column_name,
    check_description,
    issue_count,
    run_timestamp
FROM DQ_Check_Results
WHERE run_timestamp = (SELECT MAX(run_timestamp) FROM DQ_Check_Results);
```

### 6.3 Results Storage Table (Optional)

```sql
CREATE TABLE DQ_Check_Results (
    id INT IDENTITY(1,1) PRIMARY KEY,
    run_id UNIQUEIDENTIFIER NOT NULL,
    run_timestamp DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    table_name NVARCHAR(256) NOT NULL,
    dimension NVARCHAR(50) NOT NULL,
    column_name NVARCHAR(256),
    check_name NVARCHAR(256),
    check_description NVARCHAR(MAX),
    total_rows INT,
    issue_count INT,
    pass_percentage DECIMAL(5,2),
    example_keys NVARCHAR(MAX)  -- JSON array
);

CREATE INDEX IX_DQ_Results_RunTimestamp ON DQ_Check_Results(run_timestamp DESC);
CREATE INDEX IX_DQ_Results_Dimension ON DQ_Check_Results(dimension);
```

<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
---

## 7. Security Considerations

### 7.1 SQL Injection Prevention

- All table/column names are validated against regex: `^[A-Za-z_][A-Za-z0-9_]*$`
- Identifiers are wrapped in SQL Server brackets: `[TableName]`
- Parameterized queries used for all value-based predicates

### 7.2 Credential Management

<<<<<<< HEAD
=======
<<<<<<< HEAD
- Connection strings stored in `.env` files (local) or environment variables (production)
- Never hardcode credentials in source code
- Use Azure Key Vault for production deployments
- Support for Managed Identity authentication (recommended)
- API keys stored in environment variables (optional, currently disabled for development)

### 7.3 Access Control

- API key authentication available via `X-API-Key` header (optional, currently disabled)
- Rate limiting implemented using `slowapi` (configurable per endpoint)
- CORS configured via `ALLOWED_ORIGINS` environment variable
- SQL injection prevention via identifier sanitization and parameterized queries
- Custom rules only accepted when explicitly enabled via API endpoints
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
- Connection strings stored in Azure Function App Settings
- Never hardcode credentials in source code
- Use Azure Key Vault for production deployments
- Support for Managed Identity authentication (recommended)

### 7.3 Access Control

- Function uses `authLevel: function` requiring function key
- `ALLOW_REQUEST_CONFIG` disabled by default to prevent arbitrary SQL
- Custom rules only accepted when explicitly enabled
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

## 8. Performance Considerations

### 8.1 Optimization Strategies

| Strategy | Implementation |
|----------|----------------|
<<<<<<< HEAD
=======
<<<<<<< HEAD
| Chunked Queries | Column checks processed in batches of 40 (Completeness) |
| Connection Pooling | Thread-safe connection pool (Timeliness: 5-10 connections) |
| Blob Caching | LRU cache for Blob files (max 10 files, 500MB) |
| Timeout Limits | 30-second connection timeout |
| Result Limits | Pattern/type validation samples 1000 values |
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
| Chunked Queries | Column checks processed in batches of 40 |
| Connection Pooling | Single connection per request |
| Timeout Limits | 30-second connection timeout |
| Result Limits | max_examples capped at 1000 |
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

### 8.2 Expected Performance

| Table Size | Estimated Duration |
|------------|-------------------|
| < 10,000 rows | < 5 seconds |
| 10,000 - 100,000 rows | 5-15 seconds |
| 100,000 - 1,000,000 rows | 15-60 seconds |
| > 1,000,000 rows | 60+ seconds |

### 8.3 Scaling Recommendations

- For tables > 1M rows, consider:
  - Sampling strategies
  - Incremental checks (new/changed records only)
  - Async processing with queue triggers
  - Dedicated SQL read replica

---

## 9. Deployment

### 9.1 Prerequisites

- Azure Subscription
<<<<<<< HEAD
=======
<<<<<<< HEAD
- Azure SQL Database
- Azure Blob Storage (for Timeliness and Validity)
- Python 3.9+ installed locally
- ODBC Driver 18 for SQL Server

### 9.2 Local Development Setup

**For each sub-dimension:**

1. **Navigate to sub-dimension directory**
   ```bash
   cd Completeness  # or Consistency, Timeliness, Validity
   ```

2. **Create virtual environment**
   ```bash
   python -m venv venv
   .\venv\Scripts\Activate.ps1  # Windows PowerShell
   # or
   source venv/bin/activate  # Linux/Mac
   ```

3. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Configure environment variables**
   - Copy `.env.example` to `.env` (if exists)
   - Set `SQL_CONNECTION_STRING` and other required variables

5. **Start the API server**
   ```bash
   # Completeness (Port 8000)
   uvicorn Main:app --host 0.0.0.0 --port 8000 --reload
   
   # Consistency (Port 8001)
   uvicorn Main:app --host 0.0.0.0 --port 8001 --reload
   
   # Timeliness (Port 8004)
   uvicorn Main:app --host 0.0.0.0 --port 8004 --reload
   
   # Validity (Port 8002)
   uvicorn Main:app --host 0.0.0.0 --port 8002 --reload
   ```

6. **Access API documentation**
   - Open browser to `http://localhost:8000/docs` (or respective port)
   - Interactive Swagger UI for testing endpoints

### 9.3 Production Deployment

**Option 1: Azure App Service**
```bash
# Create App Service
az webapp create \
  --name dq-completeness-api \
  --resource-group your-rg \
  --plan your-app-service-plan \
  --runtime "PYTHON|3.9"

# Deploy code
az webapp up --name dq-completeness-api --resource-group your-rg
```

**Option 2: Azure Container Instances**
- Containerize each API using Docker
- Deploy to Azure Container Instances or Azure Kubernetes Service

**Option 3: Azure Functions**
- Convert FastAPI apps to Azure Functions
- Use HTTP trigger bindings

=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
- Azure Function App (Python 3.9+)
- Azure SQL Database
- ODBC Driver 18 installed on Function App

### 9.2 Deployment Steps

1. **Create Azure Function App**
   ```bash
   az functionapp create \
     --name dq-scanner-func \
     --resource-group your-rg \
     --consumption-plan-location eastus \
     --runtime python \
     --runtime-version 3.9 \
     --functions-version 4 \
     --storage-account yourstorageacct
   ```

2. **Configure Application Settings**
   ```bash
   az functionapp config appsettings set \
     --name dq-scanner-func \
     --resource-group your-rg \
     --settings \
       SQL_CONNECTION_STRING="Driver={ODBC Driver 18...}" \
       DQ_TABLE="YourTable" \
       DQ_SCHEMA="dbo" \
       DQ_PRIMARY_KEY="ID"
   ```

3. **Deploy Function Code**
   ```bash
   func azure functionapp publish dq-scanner-func
   ```

### 9.3 Local Development

```bash
# Install dependencies
pip install -r requirements.txt

# Start local function
func start

# Test endpoint
curl http://localhost:7071/api/data-quality/scan?details=true
```

<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
---

## 10. Monitoring & Logging

<<<<<<< HEAD
=======
<<<<<<< HEAD
### 10.1 Logging Configuration

Each API implements structured logging:
- **File Logging**: `{dimension}_api.log` (e.g., `timeliness_api.log`)
- **Console Logging**: Standard output for development
- **Log Format**: `%(asctime)s - %(name)s - %(levelname)s - %(message)s`

### 10.2 Log Events

| Level | Event | Description |
|-------|-------|-------------|
| INFO | API startup | Server started, port, production/development mode |
| INFO | Request received | Endpoint, dataset name, source type |
| INFO | Calculation complete | Score, trend, issues count |
| WARNING | Configuration issue | Missing env vars, invalid config |
| ERROR | Database error | Connection failures, query errors |
| ERROR | Calculation error | Exception during score calculation |

### 10.3 Production Monitoring

**Recommended Metrics:**
- Request rate per endpoint
- Average response time
- Error rate (4xx, 5xx)
- Score distribution trends
- Database connection pool usage

**Alerting Recommendations:**
- Alert on HTTP 500 responses
- Alert on response time > 10 seconds
- Alert on score degradation (trend < -5%)
- Alert on database connection failures
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
### 10.1 Application Insights Integration

The function logs the following events:
- Scan start/completion
- Table metadata retrieval
- Dimension check execution
- Errors and warnings

### 10.2 Log Messages

| Level | Message Pattern |
|-------|-----------------|
| INFO | `Data quality scan starting for {schema}.{table}` |
| INFO | `Data quality scan completed for {schema}.{table} - Overall: {score}%` |
| WARNING | `Bad request/config: {error}` |
| ERROR | `Database error: {error}` |
| ERROR | `Data quality scan failed` (with stack trace) |

### 10.3 Alerting Recommendations

- Alert on HTTP 500 responses
- Alert on scan duration > 5 minutes
- Alert on overall score < 80%
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

## 11. Testing

### 11.1 Test Scenarios

| Scenario | Expected Result |
|----------|-----------------|
| Valid table with good data | 200 OK, high scores |
| Valid table with quality issues | 200 OK, lower scores with issues |
| Non-existent table | 404 Not Found |
| Invalid SQL identifier | 400 Bad Request |
| Database connection failure | 500 Internal Server Error |
| Empty table | 200 OK, null scores where applicable |

### 11.2 Sample Test Data

```sql
-- Create test table with intentional quality issues
CREATE TABLE TestDataQuality (
    ID INT PRIMARY KEY,
    Name NVARCHAR(100),
    Email NVARCHAR(100),
    Phone NVARCHAR(20),
    Age INT,
    BirthDate DATE,
    Status NVARCHAR(20),
    Amount DECIMAL(10,2),
    LastUpdated DATETIME2
);

-- Insert test data with various quality issues
INSERT INTO TestDataQuality VALUES
(1, 'John Doe', 'john@example.com', '555-1234', 30, '1994-05-15', 'Active', 100.00, GETDATE()),
(2, NULL, 'invalid-email', '555-ABCD', -5, '2030-01-01', ' Pending ', -50.00, DATEADD(day, -30, GETDATE())),
(3, 'Jane Smith', 'jane@test.com', '555-5678', 200, '1850-01-01', 'Active', 250.00, GETDATE());
```

---

## 12. Future Enhancements

<<<<<<< HEAD
=======
<<<<<<< HEAD
### 12.1 Remaining Sub-Dimensions

| Dimension | Priority | Status | Notes |
|-----------|----------|--------|-------|
| **Uniqueness** | High | Planned | Semi-automated duplicate detection with merge approval |
| **Accuracy** | Medium | Planned | Manual audit framework with sampling |

### 12.2 Planned Features

| Feature | Priority | Description |
|---------|----------|-------------|
| Persistent Score History | High | Move from in-memory to database storage |
| Scheduled Execution | High | Timer-triggered daily/hourly scans |
| Real-time Progress Tracking | High | WebSocket/SignalR for autonomous remediation progress |
| Email Notifications | Medium | Alert stakeholders on quality degradation |
| Multi-Table Scanning | Medium | Scan multiple tables in single request (batch API) |
| Remediation Execution | Medium | Autonomous fix execution engine |
| Dashboard UI | High | React/Vue.js frontend for visualization |
| Power BI Integration | Medium | Power BI Dashboard for quality visualization |
| Azure Data Factory Integration | Medium | Pipeline quality gates |
| Microsoft Teams Notifications | Low | Teams webhook for alerts |
| Jira Ticket Creation | Low | Auto-create tickets for high-severity issues |

### 12.3 Integration Roadmap

- **Phase 1**: Complete Uniqueness and Accuracy sub-dimensions
- **Phase 2**: Build unified dashboard UI
- **Phase 3**: Implement autonomous remediation execution
- **Phase 4**: Integrate with Azure Data Factory and Power BI
- **Phase 5**: Add notification and alerting systems
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
### 12.1 Planned Features

| Feature | Priority | Description |
|---------|----------|-------------|
| Historical Trending | High | Store results and show quality trends over time |
| Scheduled Execution | High | Timer-triggered daily/hourly scans |
| Email Notifications | Medium | Alert stakeholders on quality degradation |
| Custom Rule Builder | Medium | UI for defining validation rules |
| Multi-Table Scanning | Medium | Scan multiple tables in single request |
| Cross-Table Consistency | Low | Referential integrity checks |
| ML Anomaly Detection | Low | Intelligent outlier detection |

### 12.2 Integration Roadmap

- Power BI Dashboard for quality visualization
- Azure Data Factory integration for pipeline quality gates
- Microsoft Teams notifications
- Jira ticket creation for quality issues
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

## 13. Appendix

### A. File Structure

```
<<<<<<< HEAD
=======
<<<<<<< HEAD
Data-Analysis-and-Insights/
├── Completeness/
│   ├── Main.py                  # Completeness API (988 lines)
│   ├── requirements.txt         # Dependencies
│   ├── .env                     # Environment variables
│   └── venv/                    # Virtual environment
├── Consistency/
│   ├── Main.py                  # Consistency API (512 lines)
│   ├── consistency_calculator.py
│   ├── database.py
│   ├── remediation_engine.py
│   ├── models.py
│   ├── requirements.txt
│   ├── .env
│   └── venv/
├── Timeliness/
│   ├── Main.py                  # Timeliness API (2414 lines)
│   ├── requirements.txt
│   ├── .env
│   ├── timeliness_api.log       # Log file
│   └── venv/
├── Validity/
│   ├── Main.py                  # Validity API (1152 lines)
│   ├── requirements.txt
│   ├── .env
│   └── venv/
└── SPEC.md                       # This specification document
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
Data Analysis and insights/
├── Main.py                  # Azure Function code (975 lines)
├── function.json            # HTTP trigger binding
├── host.json               # Function host configuration
├── requirements.txt        # Python dependencies
├── local.settings.json     # Local environment config
└── SPEC.md                 # This specification document
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
```

### B. Dependencies

<<<<<<< HEAD
```
azure-functions
pyodbc
=======
<<<<<<< HEAD
**Common Dependencies (All APIs):**
```
fastapi
uvicorn[standard]
pyodbc
python-dotenv
pydantic
```

**Timeliness & Validity Additional:**
```
azure-storage-blob
pandas
openpyxl
pyarrow
```

**Production Features (Optional):**
```
slowapi              # Rate limiting
python-multipart     # Form data support
=======
```
azure-functions
pyodbc
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
```

### C. Glossary

| Term | Definition |
|------|------------|
| DQ | Data Quality |
| PK | Primary Key |
| NULL | Missing/undefined value in database |
| Stale Data | Data older than the freshness threshold |
| Pass Rate | Percentage of records passing a quality check |

### D. References

<<<<<<< HEAD
=======
<<<<<<< HEAD
- [FastAPI Documentation](https://fastapi.tiangolo.com/)
- [Uvicorn ASGI Server](https://www.uvicorn.org/)
- [pyodbc Documentation](https://github.com/mkleehammer/pyodbc/wiki)
- [Azure Storage Blob SDK](https://docs.microsoft.com/azure/storage/blobs/storage-quickstart-blobs-python)
- [Data Quality Dimensions (DAMA)](https://www.dama.org/)
- [Azure SQL Database Documentation](https://docs.microsoft.com/azure/azure-sql/)
- [Azure App Service Python](https://docs.microsoft.com/azure/app-service/quickstart-python)
=======
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
- [Azure Functions Python Developer Guide](https://docs.microsoft.com/azure/azure-functions/functions-reference-python)
- [pyodbc Documentation](https://github.com/mkleehammer/pyodbc/wiki)
- [Data Quality Dimensions (DAMA)](https://www.dama.org/)
- [Azure SQL Database Documentation](https://docs.microsoft.com/azure/azure-sql/)
<<<<<<< HEAD
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)

---

**Document Version History**

| Version | Date | Author | Changes |
|---------|------|--------|---------|
<<<<<<< HEAD
=======
<<<<<<< HEAD
| 2.0.0 | 2026-01-15 | Shaik Abdul Kareem | Major update: Migrated from Azure Functions to FastAPI microservices architecture. Documented four implemented sub-dimensions (Completeness, Consistency, Timeliness, Validity) with detailed logic, API endpoints, remediation lanes, assessment types, and trend calculation. Added support for Azure Blob Storage. |
=======
>>>>>>> 1ba8bbdc4820287ac0cf3b7a968693161f57f257
>>>>>>> 8372fc50 (Automated Assesment Initial Commit)
| 1.1.0 | 2026-01-12 | Shaik Abdul Kareem | Added score capping (85% max for Consistency, Uniqueness, Timeliness), graduated scoring for Timeliness, weighted scoring for Completeness |
| 1.0.0 | 2026-01-06 | Shaik Abdul Kareem | Initial specification |
