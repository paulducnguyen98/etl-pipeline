# 📊 ETL Pipeline Documentation - Staging to NDS
## Tài liệu mô tả chi tiết hệ thống ETL từ Staging Database đến Normalized Data Store (NDS)

---

## 🎯 Tổng quan dự án

Dự án ETL Pipeline này được thiết kế để chuyển đổi và tải dữ liệu từ **Staging Database** vào **Normalized Data Store (NDS)** trong hệ thống Business Intelligence. Hệ thống đảm bảo:

- ✅ Xử lý đúng dữ liệu Unicode (tiếng Việt)
- ✅ Kiểm tra chất lượng dữ liệu toàn diện
- ✅ Xử lý Foreign Key dependencies an toàn
- ✅ Hỗ trợ Upsert và Insert-if-not-exists
- ✅ Logging và monitoring đầy đủ
- ✅ Reset tables an toàn cho repeated runs

---

## 🏗️ Kiến trúc hệ thống

### 1. Cấu trúc thư mục

```
etl_pipeline/
├── main_etl.py                    # Main ETL orchestrator
├── config/
│   └── db_config.py              # Database configurations
├── staging_to_nds/
│   ├── extractors/
│   │   └── staging_extract.py    # Data extraction from Staging DB
│   ├── transformers/
│   │   ├── clean_employee.py     # Employee data transformation
│   │   ├── clean_bu.py           # Business Unit transformation
│   │   ├── clean_staff_level.py  # Staff Level transformation
│   │   ├── clean_tech_group.py   # Tech Group transformation
│   │   └── clean_skill*.py       # Skills transformations
│   ├── loaders/
│   │   └── nds_load.py           # Smart loader with upsert logic
│   └── data_quality/
│       ├── dq_checks.py          # Basic DQ checks
│       └── enhanced_dq_framework.py # Advanced DQ framework
├── logs/
│   └── etl.log                   # ETL execution logs
├── reset_nds_tables.py           # Safe table reset utility
├── reset_nds_tables.sql          # SQL reset script
└── requirements.txt              # Python dependencies
```

### 2. Luồng xử lý ETL

```mermaid
graph TB
    A[Staging Database] --> B[Extract Data]
    B --> C[Transform Data]
    C --> D[Data Quality Checks]
    D --> E{DQ Pass?}
    E -->|No| F[Log Error & Stop]
    E -->|Yes| G[Load Dimensions First]
    G --> H[Update Foreign Keys]
    H --> I[Load Fact Tables]
    I --> J[NDS Database]
    
    K[Enhanced DQ Framework] --> D
    L[Unicode Handling] --> C
    M[Upsert Logic] --> G
    M --> I
```

---

## 🔄 Chi tiết quy trình ETL

### Phase 1: Data Extraction
**File**: `staging_to_nds/extractors/staging_extract.py`

- Kết nối tới Staging Database
- Trích xuất dữ liệu từ các bảng nguồn:
  - Employee data (nhân viên)
  - Business Unit (đơn vị kinh doanh)
  - Staff Level (cấp bậc)
  - Tech Group (nhóm công nghệ)
  - Skills (kỹ năng)

### Phase 2: Data Transformation
**Files**: `staging_to_nds/transformers/clean_*.py`

#### Employee Transformation (`clean_employee.py`)
- Mapping từ staging columns sang NDS schema
- Xử lý Unicode cho tên tiếng Việt
- Tạo employee_id và foreign key references
- Validate email formats và phone numbers

#### Dimension Transformations
- **BU**: Business unit normalization
- **Staff Level**: Hierarchy và description mapping
- **Tech Group**: Technology group categorization
- **Skills**: Skill categorization và level references

### Phase 3: Data Quality Checks
**Files**: `staging_to_nds/data_quality/`

#### Basic DQ Checks (`dq_checks.py`)
```python
def check_quality(df, required_fields):
    # Kiểm tra null values trong required fields
    # Return True/False và field có vấn đề
```

#### Enhanced DQ Framework (`enhanced_dq_framework.py`)
Hệ thống kiểm tra chất lượng dữ liệu toàn diện với 7 loại kiểm tra:

1. **Completeness Check** - Tính đầy đủ
   - Kiểm tra null/missing values
   - Tính phần trăm thiếu dữ liệu
   - Phân loại mức độ nghiêm trọng

2. **Uniqueness Check** - Tính duy nhất
   - Kiểm tra duplicate records
   - Validate unique constraints
   - Identify duplicate patterns

3. **Validity Check** - Tính hợp lệ
   - Format validation (email, phone, dates)
   - Data type consistency
   - Range và domain validation

4. **Consistency Check** - Tính nhất quán
   - Cross-field validation
   - Referential integrity
   - Business rule consistency

5. **Timeliness Check** - Tính kịp thời
   - Date range validation
   - Freshness checks
   - Temporal consistency

6. **Business Rules Check** - Quy tắc nghiệp vụ
   - Domain-specific validations
   - Complex business logic
   - Multi-table constraints

7. **Unicode/Encoding Check** - Kiểm tra mã hóa
   - Vietnamese text validation
   - Character encoding consistency
   - Special character handling

### Phase 4: Smart Loading Strategy
**File**: `staging_to_nds/loaders/nds_load.py`

#### Loading Strategy theo loại bảng:

1. **Safe Delete Tables** (không có child dependencies)
   ```python
   safe_delete_tables = ['SkillLevelReference']
   # DELETE + INSERT pattern
   ```

2. **Dependent Tables** (có child dependencies)
   ```python
   dependent_tables = ['bu', 'staff_level', 'tech_group', 'skill']
   # INSERT IF NOT EXISTS pattern
   ```

3. **Fact Tables** (employee)
   ```python
   # UPSERT pattern với CreateDate preservation
   ```

#### Unicode Handling
```python
def get_table_dtypes(table_name):
    # Explicit NVARCHAR types for Vietnamese text
    dtypes = {
        'full_name': NVARCHAR(255),  # Hỗ trợ tiếng Việt
        'bu_name': NVARCHAR(255),
        'description': NVARCHAR(500)
    }
```

---

## 🛡️ Data Quality Framework Chi tiết

### 1. Framework Architecture

```python
class DataQualityFramework:
    def run_complete_dq_check(self, df, table_name, rules):
        # Chạy tất cả 7 loại kiểm tra
        # Tính điểm chất lượng tổng thể
        # Generate detailed reports
```

### 2. Quality Rules Configuration

```python
# Example quality rules for employee table
employee_dq_rules = {
    'required_fields': ['employee_id', 'full_name', 'Email'],
    'unique_fields': ['employee_id', 'Email'],
    'validation_rules': {
        'Email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
        'employee_id': r'^EMP\d{4,}$'
    },
    'business_rules': {
        'hire_date_future': lambda df: df['HireDate'] <= pd.Timestamp.now(),
        'valid_department': lambda df: df['Department'].isin(valid_departments)
    },
    'text_fields': ['full_name', 'role', 'Department']
}
```

### 3. Quality Scoring System

- **Overall Score**: 0-100 based on weighted average
- **Issue Severity**: HIGH, MEDIUM, LOW
- **Status**: PASS, WARNING, FAIL
- **Detailed Reports**: Per-field và per-rule analysis

---

## 🔧 Database Schema & Relationships

### NDS Schema Overview

```sql
-- Dimension Tables (loaded first)
SkillLevelReference (SkillLevelKey, SkillLevelName)
bu (BUKey, bu_id, bu_name, description)
staff_level (StaffLevelKey, staff_level_id, staff_level_name)
tech_group (TechGroupKey, tech_group_id, tech_group_name)
skill (SkillKey, skill_id, skill_name, skill_type)

-- Fact Table (loaded after dimensions)
employee (
    EmployeeKey,
    employee_id,
    full_name,
    Email,
    HireDate,
    BUKey [FK],
    StaffLevelKey [FK],
    TechGroupKey [FK],
    CreateDate,
    LastModifiedDate
)
```

### Foreign Key Handling

1. **Load dimensions first** để tạo surrogate keys
2. **Lookup dimension keys** và update fact table
3. **Validate FK constraints** before final load

---

## 🚀 Cách sử dụng

### 1. Cấu hình môi trường

```bash
# Install dependencies
pip install -r requirements.txt

# Configure database connections in config/db_config.py
STAGING_DB = "mssql+pyodbc://..."
NDS_DB = "mssql+pyodbc://..."
```

### 2. Chạy ETL Pipeline

```bash
# Full ETL run
python main_etl.py

# Check logs
tail -f logs/etl.log
```

### 3. Reset tables (nếu cần)

```bash
# Reset all NDS tables safely
python reset_nds_tables.py

# Or use SQL directly
# Run reset_nds_tables.sql
```

### 4. Advanced DQ Checks (optional)

```python
from staging_to_nds.data_quality.enhanced_dq_framework import DataQualityFramework

dq = DataQualityFramework()
results = dq.run_complete_dq_check(df, 'employee', employee_rules)
print(f"Overall Quality Score: {results['overall_score']}")
```

---

## 📊 Monitoring & Logging

### 1. ETL Execution Logs
- **File**: `logs/etl.log`
- **Format**: Timestamp + Message
- **Levels**: INFO, WARNING, ERROR

### 2. Data Quality Reports
- Detailed per-table quality metrics
- Issue severity classification
- Historical quality trends (future)

### 3. Performance Metrics
- Records processed per table
- Execution time per phase
- Success/failure rates

---

## 🛠️ Production Best Practices

### 1. **Incremental Loading** (Future Enhancement)
```python
# CDC-based incremental loading
def extract_incremental_data(last_run_timestamp):
    # Extract only changed records since last run
    pass
```

### 2. **Slowly Changing Dimensions (SCD)**
```python
# Type 2 SCD implementation
def handle_scd_type2(existing_record, new_record):
    # Close old record, insert new version
    pass
```

### 3. **Error Handling & Recovery**
- Comprehensive exception handling
- Rollback capabilities
- Data lineage tracking
- Restart from failure point

### 4. **Performance Optimization**
- Bulk loading strategies
- Parallel processing
- Index optimization
- Connection pooling

### 5. **Security & Compliance**
- Data encryption in transit/rest
- Access control & auditing
- PII data masking
- Compliance reporting

---

## 🚨 Common Issues & Solutions

### 1. Unicode/Vietnamese Text Issues
**Problem**: Garbled Vietnamese characters
**Solution**: 
```python
# Use NVARCHAR explicitly
dtypes = {'full_name': NVARCHAR(255)}
df.to_sql('table', engine, dtype=dtypes)
```

### 2. Foreign Key Constraint Violations
**Problem**: FK constraint errors during load
**Solution**: 
```python
# Load dimensions first, then facts
# Use INSERT IF NOT EXISTS for dependent tables
```

### 3. Data Quality Failures
**Problem**: ETL stops due to DQ check failures
**Solution**:
```python
# Configure appropriate thresholds
# Use WARNING vs FAIL statuses appropriately
```

### 4. Large Dataset Performance
**Problem**: Slow processing for large datasets
**Solution**:
```python
# Implement chunked processing
# Use bulk operations
# Optimize SQL queries
```

---

## 📈 Future Enhancements

### 1. **Real-time ETL**
- Stream processing with Apache Kafka
- Near real-time data updates
- Event-driven architecture

### 2. **Advanced Analytics Integration**
- ML model integration
- Anomaly detection
- Predictive data quality

### 3. **Cloud Migration**
- Azure/AWS cloud deployment
- Serverless ETL functions
- Container orchestration

### 4. **Enhanced Monitoring**
- Grafana dashboards
- Alerting system
- Performance analytics

---

## 👥 Team & Maintenance

### Responsibilities
- **Data Engineers**: ETL pipeline maintenance
- **DBA**: Database optimization & monitoring
- **Business Analysts**: Data quality rules definition
- **DevOps**: Deployment & infrastructure

### Support Contacts
- Technical Issues: [Your Team]
- Business Rules: [Business Team]
- Infrastructure: [DevOps Team]

---

## 📚 References

- [SQL Server Unicode Best Practices](https://docs.microsoft.com/en-us/sql/relational-databases/collations/collation-and-unicode-support)
- [pandas DataFrame.to_sql documentation](https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.to_sql.html)
- [SQLAlchemy Data Types](https://docs.sqlalchemy.org/en/14/core/type_basics.html)
- [Data Quality Framework Design Patterns](https://www.oreilly.com/library/view/data-quality-fundamentals/9781492096238/)

---

*Last Updated: [Current Date]*
*Version: 1.0*
