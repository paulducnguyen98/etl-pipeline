# 🚀 ETL Pipeline - Staging to NDS
## Business Intelligence ETL System with Advanced Data Quality Framework

---

## 📋 Tổng quan dự án

Hệ thống ETL (Extract, Transform, Load) chuyên nghiệp để tải dữ liệu từ **Staging Database** vào **Normalized Data Store (NDS)** trong hệ thống Business Intelligence. Hệ thống bao gồm:

- ✅ **ETL Pipeline hoàn chỉnh** với Extract → Transform → Load
- ✅ **Advanced Data Quality Framework** với 7 loại kiểm tra chất lượng
- ✅ **Unicode/Vietnamese text support** 
- ✅ **Smart loading strategies** (Upsert, Insert-if-not-exists)
- ✅ **Foreign Key dependency handling**
- ✅ **Comprehensive logging & monitoring**
- ✅ **Safe table reset utilities**

---

## 🛠️ Cài đặt và Cấu hình

### 1. Cài đặt Dependencies

```bash
# Install Python packages
pip install -r requirements.txt

# Or use pip module
python -m pip install -r requirements.txt
```

### 2. Cấu hình Database

Chỉnh sửa file `config/db_config.py`:

```python
# Staging Database connection
STAGING_DB = "mssql+pyodbc://username:password@server/staging_db?driver=ODBC+Driver+17+for+SQL+Server"

# NDS Database connection  
NDS_DB = "mssql+pyodbc://username:password@server/nds_db?driver=ODBC+Driver+17+for+SQL+Server"
```

### 3. Kiểm tra Kết nối

```bash
python -c "from config.db_config import *; print('Config loaded successfully')"
```

---

## 🚀 Cách sử dụng

### 1. Chạy ETL Pipeline đầy đủ

```bash
# Chạy toàn bộ ETL process
python main_etl.py
```

### 2. Reset NDS Tables (nếu cần)

```bash
# Reset tất cả tables trong NDS (an toàn với FK constraints)
python reset_nds_tables.py

# Hoặc chạy SQL script trực tiếp
# Chạy file reset_nds_tables.sql trong SQL Server Management Studio
```

### 3. Kiểm tra Logs

```bash
# Xem logs realtime
Get-Content logs/etl.log -Wait  # PowerShell
# tail -f logs/etl.log          # Linux/Mac
```

---

## 📊 Quy trình ETL Chi tiết

### Phase 1: Extract (Trích xuất)
- Kết nối tới Staging Database
- Trích xuất dữ liệu từ các bảng nguồn
- Validate connection và table structure

### Phase 2: Transform (Chuyển đổi)
- Employee data transformation với Unicode support
- Dimension table normalization (BU, Staff Level, Tech Group, Skills)
- Foreign key mapping và reference handling
- Data type conversion và validation

### Phase 3: Data Quality Checks
- **7 loại kiểm tra chất lượng dữ liệu**:
  1. Completeness (tính đầy đủ)
  2. Uniqueness (tính duy nhất)  
  3. Validity (tính hợp lệ)
  4. Consistency (tính nhất quán)
  5. Timeliness (tính kịp thời)
  6. Business Rules (quy tắc nghiệp vụ)
  7. Unicode/Encoding (mã hóa)

### Phase 4: Load (Tải dữ liệu)
- **Smart Loading Strategy**:
  - Dimension tables: INSERT IF NOT EXISTS
  - Fact tables: UPSERT với CreateDate preservation
  - Unicode handling với explicit NVARCHAR types
  - Foreign key dependency resolution

---

## 📁 Cấu trúc Project

```
etl_pipeline/
├── main_etl.py                           # 🎯 Main ETL orchestrator
├── config/
│   └── db_config.py                      # 🔧 Database configurations
├── staging_to_nds/
│   ├── extractors/
│   │   └── staging_extract.py           # 📥 Data extraction
│   ├── transformers/
│   │   ├── clean_employee.py            # 👥 Employee transformation
│   │   ├── clean_bu.py                  # 🏢 Business Unit transformation
│   │   ├── clean_staff_level.py         # 📊 Staff Level transformation
│   │   ├── clean_tech_group.py          # 💻 Tech Group transformation
│   │   └── clean_skill*.py              # 🎯 Skills transformations
│   ├── loaders/
│   │   └── nds_load.py                  # 📤 Smart loader with upsert
│   └── data_quality/
│       ├── dq_checks.py                 # ✅ Basic DQ checks
│       └── enhanced_dq_framework.py     # 🔍 Advanced DQ framework
├── logs/
│   └── etl.log                          # 📝 ETL execution logs
├── reset_nds_tables.py                  # 🔄 Safe table reset utility
├── reset_nds_tables.sql                 # 🗄️ SQL reset script
├── ETL_Pipeline_Documentation.md         # 📖 Comprehensive documentation
├── Data_Quality_Framework_Documentation.md # 📋 DQ framework details
└── requirements.txt                      # 📦 Python dependencies
```

---

## 🔍 Data Quality Framework

### Sử dụng Basic DQ Checks

```python
from staging_to_nds.data_quality.dq_checks import check_quality

# Basic completeness check
dq_passed, issue_col = check_quality(employee_df, ['employee_id', 'full_name', 'Email'])
if not dq_passed:
    print(f"Data quality issue in column: {issue_col}")
```

### Sử dụng Enhanced DQ Framework

```python
from staging_to_nds.data_quality.enhanced_dq_framework import DataQualityFramework

# Initialize framework
dq = DataQualityFramework()

# Define quality rules
employee_rules = {
    'required_fields': ['employee_id', 'full_name', 'Email'],
    'unique_fields': ['employee_id', 'Email'],
    'validation_rules': {
        'Email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
        'employee_id': r'^EMP\d{4,}$'
    },
    'text_fields': ['full_name', 'Department']
}

# Run comprehensive quality check
results = dq.run_complete_dq_check(employee_df, 'employee', employee_rules)

print(f"Overall Quality Score: {results['overall_score']:.2f}")
print(f"Status: {results['checks']['completeness']['status']}")
```

---

## 🛡️ Xử lý Lỗi thường gặp

### 1. Unicode/Vietnamese Text Issues

**Lỗi**: Ký tự tiếng Việt bị lỗi font
**Giải pháp**: 
```python
# Framework tự động sử dụng NVARCHAR types
dtypes = {'full_name': NVARCHAR(255)}
df.to_sql('table', engine, dtype=dtypes)
```

### 2. Foreign Key Constraint Violations  

**Lỗi**: FK constraint error khi load
**Giải pháp**:
```python
# Load dimension tables trước, fact tables sau
# Sử dụng INSERT IF NOT EXISTS cho dependent tables
```

### 3. Data Quality Check Failures

**Lỗi**: ETL dừng do DQ check fail
**Giải pháp**:
```python
# Điều chỉnh thresholds trong rules
# Sử dụng WARNING thay vì FAIL cho non-critical issues
```

---

## 📊 Monitoring & Performance

### 1. Logs và Monitoring

```bash
# Xem ETL performance metrics
grep "Successfully loaded" logs/etl.log

# Xem errors
grep "ERROR" logs/etl.log

# Xem data quality issues  
grep "Data Quality Issue" logs/etl.log
```

### 2. Quality Score Tracking

```python
# Track quality scores over time
def track_quality_metrics():
    results = dq.run_complete_dq_check(df, 'employee', rules)
    
    # Log quality score
    logging.info(f"Quality Score: {results['overall_score']}")
    
    # Save detailed results
    dq.save_results_to_file(results, f'reports/dq_{datetime.now().strftime("%Y%m%d")}.json')
```

---

## 🔧 Customization và Mở rộng

### 1. Thêm Transformer mới

```python
# staging_to_nds/transformers/clean_new_table.py
def transform_new_table(df):
    """Transform new table data"""
    # Implement transformation logic
    return transformed_df
```

### 2. Thêm Business Rules mới

```python
# Trong enhanced_dq_framework usage
business_rules = {
    'custom_rule': {
        'function': lambda df: df['field'] > 0,
        'description': 'Field must be positive',
        'severity': 'HIGH'
    }
}
```

### 3. Thêm Data Source mới

```python
# staging_to_nds/extractors/new_source_extract.py
def extract_new_source_data(engine):
    """Extract from new data source"""
    # Implement extraction logic
    return df
```

---

## 📚 Tài liệu chi tiết

- **[ETL Pipeline Documentation](ETL_Pipeline_Documentation.md)** - Tài liệu kỹ thuật đầy đủ
- **[Data Quality Framework Documentation](Data_Quality_Framework_Documentation.md)** - Hướng dẫn DQ framework

---

## 🎯 Production Best Practices

### 1. Scheduling và Automation

```bash
# Sử dụng Windows Task Scheduler hoặc cron
# Chạy ETL hàng ngày lúc 2:00 AM
0 2 * * * cd /path/to/etl_pipeline && python main_etl.py
```

### 2. Backup và Recovery

```bash
# Backup NDS trước khi chạy ETL
sqlcmd -S server -d nds_db -Q "BACKUP DATABASE nds_db TO DISK='backup_path'"

# Chạy ETL
python main_etl.py

# Verify results
python -c "from config.db_config import *; # validation script"
```

### 3. Performance Monitoring

```python
# Monitor ETL execution time
import time
start_time = time.time()
# ... ETL execution ...
execution_time = time.time() - start_time
logging.info(f"ETL completed in {execution_time:.2f} seconds")
```

---

## 🚨 Support & Troubleshooting

### Common Issues

1. **Connection timeout**: Kiểm tra connection string và network
2. **Memory issues**: Sử dụng chunked processing cho large datasets  
3. **Unicode errors**: Đảm bảo database collation hỗ trợ Unicode
4. **FK violations**: Kiểm tra load order của tables

### Debugging Commands

```bash
# Test database connections
python -c "from sqlalchemy import create_engine; from config.db_config import *; create_engine(STAGING_DB).connect()"

# Check table structures
python -c "import pandas as pd; from config.db_config import *; from sqlalchemy import create_engine; print(pd.read_sql('SELECT * FROM INFORMATION_SCHEMA.TABLES', create_engine(STAGING_DB)))"

# Validate transformed data
python -c "from main_etl import *; # Add debugging code"
```

---

## 🏆 Features & Capabilities

- ✅ **Production-ready ETL pipeline**
- ✅ **Advanced data quality framework** (7 dimensions)  
- ✅ **Unicode/Vietnamese text support**
- ✅ **Smart loading strategies** (upsert, insert-if-not-exists)
- ✅ **Foreign key dependency handling**
- ✅ **Comprehensive logging**
- ✅ **Safe table reset utilities**
- ✅ **Configurable business rules**
- ✅ **Performance monitoring**
- ✅ **Error handling & recovery**

---

## 📞 Contact & Support

- **Technical Issues**: [Your Development Team]
- **Business Rules**: [Business Analysis Team]  
- **Infrastructure**: [DevOps Team]
- **Documentation**: [Data Engineering Team]

---

*Last Updated: December 2024*
*Version: 1.0 - Production Ready*
