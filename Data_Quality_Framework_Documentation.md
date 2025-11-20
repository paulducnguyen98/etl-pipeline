# 🔍 Enhanced Data Quality Framework - Technical Documentation
## Tài liệu kỹ thuật chi tiết về hệ thống kiểm tra chất lượng dữ liệu nâng cao

---

## 🎯 Tổng quan Framework

Enhanced Data Quality Framework là một hệ thống kiểm tra chất lượng dữ liệu toàn diện được thiết kế cho ETL pipeline. Framework này cung cấp 7 loại kiểm tra chất lượng dữ liệu khác nhau với khả năng:

- ✅ **Multi-dimensional Quality Assessment** - Đánh giá chất lượng đa chiều
- ✅ **Configurable Business Rules** - Quy tắc nghiệp vụ có thể cấu hình
- ✅ **Unicode/Vietnamese Text Validation** - Xác thực văn bản tiếng Việt
- ✅ **Severity-based Issue Classification** - Phân loại vấn đề theo mức độ nghiêm trọng
- ✅ **Comprehensive Reporting** - Báo cáo toàn diện
- ✅ **Quality Scoring System** - Hệ thống chấm điểm chất lượng

---

## 🏗️ Architecture Overview

### Class Structure

```python
class DataQualityFramework:
    def __init__(self):
        self.dq_results = {}
        self.logger = logging.getLogger(__name__)
    
    # Main orchestrator method
    def run_complete_dq_check(self, df, table_name, rules) -> Dict
    
    # 7 Core quality check methods
    def check_completeness(self, df, required_fields) -> Dict
    def check_uniqueness(self, df, unique_fields) -> Dict
    def check_validity(self, df, validation_rules) -> Dict
    def check_consistency(self, df, consistency_rules) -> Dict
    def check_timeliness(self, df, timeliness_rules) -> Dict
    def check_business_rules(self, df, business_rules) -> Dict
    def check_encoding(self, df, text_fields) -> Dict
    
    # Utility methods
    def calculate_overall_score(self, checks) -> float
    def generate_dq_report(self, results) -> str
    def save_results_to_file(self, results, filepath) -> None
```

---

## 📊 Seven Dimensions of Data Quality

### 1. 🎯 Completeness Check - Kiểm tra tính đầy đủ

**Mục đích**: Đảm bảo không có dữ liệu thiếu trong các trường bắt buộc

**Implementation**:
```python
def check_completeness(self, df: pd.DataFrame, required_fields: List[str]) -> Dict:
    completeness_results = {
        'status': 'PASS',
        'score': 100.0,
        'issues': []
    }
    
    for field in required_fields:
        if field in df.columns:
            null_count = df[field].isnull().sum()
            null_percentage = (null_count / len(df)) * 100
            
            if null_percentage > 0:
                issue = {
                    'field': field,
                    'null_count': int(null_count),
                    'null_percentage': round(null_percentage, 2),
                    'severity': 'HIGH' if null_percentage > 10 else 
                               'MEDIUM' if null_percentage > 5 else 'LOW'
                }
                completeness_results['issues'].append(issue)
```

**Severity Classification**:
- **HIGH**: > 10% missing data
- **MEDIUM**: 5-10% missing data
- **LOW**: < 5% missing data

**Usage Example**:
```python
# Required fields for employee table
required_fields = ['employee_id', 'full_name', 'Email', 'HireDate']
completeness_result = dq.check_completeness(employee_df, required_fields)
```

### 2. 🔢 Uniqueness Check - Kiểm tra tính duy nhất

**Mục đích**: Phát hiện các bản ghi trùng lặp trong các trường phải duy nhất

**Implementation**:
```python
def check_uniqueness(self, df: pd.DataFrame, unique_fields: List[str]) -> Dict:
    uniqueness_results = {
        'status': 'PASS',
        'score': 100.0,
        'issues': []
    }
    
    for field in unique_fields:
        if field in df.columns:
            total_count = len(df[field].dropna())
            unique_count = df[field].nunique()
            duplicate_count = total_count - unique_count
            
            if duplicate_count > 0:
                duplicate_percentage = (duplicate_count / total_count) * 100
                
                # Find actual duplicate values
                duplicates = df[df.duplicated(subset=[field], keep=False)]
                duplicate_values = duplicates[field].unique().tolist()
                
                issue = {
                    'field': field,
                    'duplicate_count': duplicate_count,
                    'duplicate_percentage': round(duplicate_percentage, 2),
                    'duplicate_values': duplicate_values[:10],  # Show first 10
                    'severity': 'HIGH' if duplicate_percentage > 5 else 
                               'MEDIUM' if duplicate_percentage > 1 else 'LOW'
                }
                uniqueness_results['issues'].append(issue)
```

**Usage Example**:
```python
# Unique fields for employee table
unique_fields = ['employee_id', 'Email']
uniqueness_result = dq.check_uniqueness(employee_df, unique_fields)
```

### 3. ✅ Validity Check - Kiểm tra tính hợp lệ

**Mục đích**: Xác thực format và data type của các trường dữ liệu

**Implementation**:
```python
def check_validity(self, df: pd.DataFrame, validation_rules: Dict) -> Dict:
    validity_results = {
        'status': 'PASS',
        'score': 100.0,
        'issues': []
    }
    
    for field, rule in validation_rules.items():
        if field in df.columns:
            if isinstance(rule, str):  # Regex pattern
                pattern = re.compile(rule)
                invalid_mask = ~df[field].astype(str).str.match(pattern, na=False)
                invalid_count = invalid_mask.sum()
                
                if invalid_count > 0:
                    invalid_percentage = (invalid_count / len(df)) * 100
                    invalid_samples = df[invalid_mask][field].head(5).tolist()
                    
                    issue = {
                        'field': field,
                        'rule': rule,
                        'invalid_count': invalid_count,
                        'invalid_percentage': round(invalid_percentage, 2),
                        'invalid_samples': invalid_samples,
                        'severity': 'HIGH' if invalid_percentage > 10 else 
                                   'MEDIUM' if invalid_percentage > 5 else 'LOW'
                    }
                    validity_results['issues'].append(issue)
```

**Common Validation Rules**:
```python
validation_rules = {
    'Email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
    'employee_id': r'^EMP\d{4,}$',
    'PhoneNumber': r'^\+?[1-9]\d{1,14}$',
    'Department': r'^[A-Z]{2,10}$'
}
```

### 4. 🔗 Consistency Check - Kiểm tra tính nhất quán

**Mục đích**: Đảm bảo tính nhất quán giữa các trường liên quan

**Implementation**:
```python
def check_consistency(self, df: pd.DataFrame, consistency_rules: Dict) -> Dict:
    consistency_results = {
        'status': 'PASS',
        'score': 100.0,
        'issues': []
    }
    
    for rule_name, rule_func in consistency_rules.items():
        try:
            # Rule function returns boolean mask where True = consistent
            consistent_mask = rule_func(df)
            inconsistent_count = (~consistent_mask).sum()
            
            if inconsistent_count > 0:
                inconsistent_percentage = (inconsistent_count / len(df)) * 100
                inconsistent_records = df[~consistent_mask].head(5)
                
                issue = {
                    'rule_name': rule_name,
                    'inconsistent_count': inconsistent_count,
                    'inconsistent_percentage': round(inconsistent_percentage, 2),
                    'sample_records': inconsistent_records.to_dict('records'),
                    'severity': 'HIGH' if inconsistent_percentage > 5 else 
                               'MEDIUM' if inconsistent_percentage > 2 else 'LOW'
                }
                consistency_results['issues'].append(issue)
```

**Consistency Rules Examples**:
```python
consistency_rules = {
    'hire_date_not_future': lambda df: df['HireDate'] <= pd.Timestamp.now(),
    'end_date_after_start': lambda df: (
        df['EndDate'].isna() | (df['EndDate'] >= df['HireDate'])
    ),
    'senior_staff_higher_salary': lambda df: (
        ~((df['StaffLevel'] == 'Senior') & (df['Salary'] < 50000))
    )
}
```

### 5. ⏰ Timeliness Check - Kiểm tra tính kịp thời

**Mục đích**: Đảm bảo dữ liệu được cập nhật kịp thời và trong khoảng thời gian hợp lý

**Implementation**:
```python
def check_timeliness(self, df: pd.DataFrame, timeliness_rules: Dict) -> Dict:
    timeliness_results = {
        'status': 'PASS',
        'score': 100.0,
        'issues': []
    }
    
    current_time = datetime.now()
    
    for field, rules in timeliness_rules.items():
        if field in df.columns and not df[field].empty:
            # Convert to datetime if not already
            date_series = pd.to_datetime(df[field], errors='coerce')
            
            # Check for various timeliness rules
            if 'max_age_days' in rules:
                max_age = timedelta(days=rules['max_age_days'])
                old_records = date_series < (current_time - max_age)
                old_count = old_records.sum()
                
                if old_count > 0:
                    old_percentage = (old_count / len(df)) * 100
                    issue = {
                        'field': field,
                        'rule': 'max_age_days',
                        'threshold': rules['max_age_days'],
                        'old_records_count': old_count,
                        'old_records_percentage': round(old_percentage, 2),
                        'severity': 'HIGH' if old_percentage > 20 else 
                                   'MEDIUM' if old_percentage > 10 else 'LOW'
                    }
                    timeliness_results['issues'].append(issue)
```

**Timeliness Rules Examples**:
```python
timeliness_rules = {
    'LastModifiedDate': {
        'max_age_days': 30,  # Records shouldn't be older than 30 days
        'future_allowed': False
    },
    'HireDate': {
        'min_date': '1950-01-01',
        'max_date': datetime.now(),
        'future_allowed': False
    }
}
```

### 6. 🏢 Business Rules Check - Kiểm tra quy tắc nghiệp vụ

**Mục đích**: Kiểm tra các quy tắc nghiệp vụ phức tạp và logic domain-specific

**Implementation**:
```python
def check_business_rules(self, df: pd.DataFrame, business_rules: Dict) -> Dict:
    business_results = {
        'status': 'PASS',
        'score': 100.0,
        'issues': []
    }
    
    for rule_name, rule_config in business_rules.items():
        try:
            rule_func = rule_config['function']
            threshold = rule_config.get('threshold', 0)
            
            # Execute business rule function
            violations_mask = ~rule_func(df)
            violation_count = violations_mask.sum()
            
            if violation_count > threshold:
                violation_percentage = (violation_count / len(df)) * 100
                violation_samples = df[violations_mask].head(3)
                
                issue = {
                    'rule_name': rule_name,
                    'description': rule_config.get('description', ''),
                    'violation_count': violation_count,
                    'violation_percentage': round(violation_percentage, 2),
                    'threshold': threshold,
                    'sample_violations': violation_samples.to_dict('records'),
                    'severity': rule_config.get('severity', 'MEDIUM')
                }
                business_results['issues'].append(issue)
```

**Business Rules Examples**:
```python
business_rules = {
    'valid_department_staff_level': {
        'function': lambda df: df.apply(
            lambda row: (row['Department'] == 'IT' and row['StaffLevel'] in ['Junior', 'Senior', 'Lead']) or
                       (row['Department'] == 'HR' and row['StaffLevel'] in ['Specialist', 'Manager']),
            axis=1
        ),
        'description': 'Staff level must be appropriate for department',
        'severity': 'HIGH',
        'threshold': 0
    },
    'reasonable_salary_range': {
        'function': lambda df: (df['Salary'] >= 20000) & (df['Salary'] <= 200000),
        'description': 'Salary must be within reasonable range',
        'severity': 'MEDIUM',
        'threshold': 0
    }
}
```

### 7. 🌏 Unicode/Encoding Check - Kiểm tra mã hóa

**Mục đích**: Đảm bảo văn bản tiếng Việt và Unicode được xử lý đúng cách

**Implementation**:
```python
def check_encoding(self, df: pd.DataFrame, text_fields: List[str]) -> Dict:
    encoding_results = {
        'status': 'PASS',
        'score': 100.0,
        'issues': []
    }
    
    for field in text_fields:
        if field in df.columns:
            text_series = df[field].astype(str)
            
            # Check for encoding issues
            encoding_issues = 0
            problematic_chars = []
            
            for text in text_series.dropna():
                # Check for common encoding problems
                if '?' in text or '???' in text:
                    encoding_issues += 1
                    problematic_chars.append(text)
                
                # Check for Vietnamese characters
                vietnamese_pattern = r'[àáảãạăắằẳẵặâấầẩẫậèéẻẽẹêềếểễệìíỉĩịòóỏõọôốồổỗộơớờởỡợùúủũụưứừửữựỳýỷỹỵđĐ]'
                if re.search(vietnamese_pattern, text.lower()):
                    # Ensure proper Unicode handling
                    try:
                        text.encode('utf-8').decode('utf-8')
                    except UnicodeError:
                        encoding_issues += 1
                        problematic_chars.append(text)
            
            if encoding_issues > 0:
                issue_percentage = (encoding_issues / len(text_series.dropna())) * 100
                issue = {
                    'field': field,
                    'encoding_issues_count': encoding_issues,
                    'encoding_issues_percentage': round(issue_percentage, 2),
                    'sample_problematic_texts': problematic_chars[:5],
                    'severity': 'HIGH' if issue_percentage > 5 else 
                               'MEDIUM' if issue_percentage > 1 else 'LOW'
                }
                encoding_results['issues'].append(issue)
```

---

## 📊 Quality Scoring System

### Overall Score Calculation

```python
def calculate_overall_score(self, checks: Dict) -> float:
    """
    Calculate weighted overall quality score
    """
    weights = {
        'completeness': 0.20,    # 20%
        'uniqueness': 0.15,      # 15%
        'validity': 0.20,        # 20%
        'consistency': 0.15,     # 15%
        'timeliness': 0.10,      # 10%
        'business_rules': 0.15,  # 15%
        'encoding': 0.05         # 5%
    }
    
    weighted_score = 0
    total_weight = 0
    
    for check_type, weight in weights.items():
        if check_type in checks:
            weighted_score += checks[check_type]['score'] * weight
            total_weight += weight
    
    return weighted_score / total_weight if total_weight > 0 else 0
```

### Quality Thresholds

- **Excellent**: 95-100
- **Good**: 85-94
- **Fair**: 70-84
- **Poor**: 50-69
- **Critical**: < 50

---

## 📋 Usage Examples

### 1. Complete Quality Check for Employee Table

```python
from staging_to_nds.data_quality.enhanced_dq_framework import DataQualityFramework

# Initialize framework
dq = DataQualityFramework()

# Define quality rules for employee table
employee_rules = {
    'required_fields': ['employee_id', 'full_name', 'Email', 'HireDate'],
    'unique_fields': ['employee_id', 'Email'],
    'validation_rules': {
        'Email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
        'employee_id': r'^EMP\d{4,}$',
        'PhoneNumber': r'^\+?[0-9\s\-\(\)]{10,15}$'
    },
    'consistency_rules': {
        'hire_date_not_future': lambda df: df['HireDate'] <= pd.Timestamp.now(),
        'end_date_after_hire': lambda df: (
            df['EndDate'].isna() | (df['EndDate'] >= df['HireDate'])
        )
    },
    'timeliness_rules': {
        'HireDate': {'min_date': '1950-01-01', 'future_allowed': False},
        'LastModifiedDate': {'max_age_days': 30}
    },
    'business_rules': {
        'valid_department_combination': {
            'function': lambda df: df['Department'].isin(['IT', 'HR', 'Finance', 'Marketing']),
            'description': 'Department must be in allowed list',
            'severity': 'HIGH'
        }
    },
    'text_fields': ['full_name', 'Department', 'role']
}

# Run complete quality check
results = dq.run_complete_dq_check(employee_df, 'employee', employee_rules)

# Print results
print(f"Overall Quality Score: {results['overall_score']:.2f}")
print(f"Total Records: {results['total_records']}")

for check_type, check_result in results['checks'].items():
    print(f"\n{check_type.upper()} - Status: {check_result['status']}, Score: {check_result['score']:.2f}")
    if check_result['issues']:
        for issue in check_result['issues']:
            print(f"  - {issue}")
```

### 2. Custom Business Rule Example

```python
def validate_vietnamese_names(df):
    """Custom business rule to validate Vietnamese names"""
    vietnamese_pattern = r'^[a-zA-ZàáảãạăắằẳẵặâấầẩẫậèéẻẽẹêềếểễệìíỉĩịòóỏõọôốồổỗộơớờởỡợùúủũụưứừửữựỳýỷỹỵđĐ\s]+$'
    return df['full_name'].str.match(vietnamese_pattern, na=False)

# Add to business rules
business_rules = {
    'valid_vietnamese_names': {
        'function': validate_vietnamese_names,
        'description': 'Names should contain only Vietnamese characters and spaces',
        'severity': 'MEDIUM'
    }
}
```

### 3. Automated Reporting

```python
# Generate detailed report
report = dq.generate_dq_report(results)
print(report)

# Save results to file
dq.save_results_to_file(results, 'logs/dq_report_employee_20241217.json')

# Generate HTML report (future enhancement)
# dq.generate_html_report(results, 'reports/employee_dq_report.html')
```

---

## 🔧 Integration with ETL Pipeline

### 1. Integration in main_etl.py

```python
def run_enhanced_dq_checks(df, table_name, rules):
    """Run enhanced DQ checks before loading data"""
    dq = DataQualityFramework()
    results = dq.run_complete_dq_check(df, table_name, rules)
    
    # Log results
    logging.info(f"DQ Check for {table_name}: Score={results['overall_score']:.2f}")
    
    # Determine if ETL should continue
    if results['overall_score'] < 70:  # Critical threshold
        logging.error(f"Critical data quality issues in {table_name}")
        return False, results
    elif results['overall_score'] < 85:  # Warning threshold
        logging.warning(f"Data quality warnings in {table_name}")
        return True, results
    else:
        logging.info(f"Data quality check passed for {table_name}")
        return True, results

# Usage in ETL
dq_passed, dq_results = run_enhanced_dq_checks(employee_df, 'employee', employee_rules)
if not dq_passed:
    raise Exception(f"Data quality check failed for employee table")
```

### 2. Configuration-driven Quality Rules

```python
# config/dq_rules.py
DQ_RULES = {
    'employee': {
        'required_fields': ['employee_id', 'full_name', 'Email'],
        'unique_fields': ['employee_id', 'Email'],
        # ... other rules
    },
    'bu': {
        'required_fields': ['bu_id', 'bu_name'],
        'unique_fields': ['bu_id'],
        # ... other rules
    }
}

# Load rules from config
from config.dq_rules import DQ_RULES
employee_rules = DQ_RULES['employee']
```

---

## 📊 Monitoring & Alerting

### 1. Quality Metrics Dashboard (Future)

```python
def create_quality_dashboard():
    """Create quality metrics dashboard"""
    metrics = {
        'daily_quality_scores': [],
        'issue_trends': {},
        'table_quality_comparison': {}
    }
    # Implementation for dashboard creation
```

### 2. Quality Alerts

```python
def send_quality_alert(results):
    """Send alert if quality score drops below threshold"""
    if results['overall_score'] < 70:
        # Send email/Slack notification
        alert_message = f"CRITICAL: Data quality score for {results['table_name']} is {results['overall_score']:.2f}"
        # send_notification(alert_message)
```

---

## 🚀 Performance Optimization

### 1. Parallel Processing

```python
from concurrent.futures import ThreadPoolExecutor

def run_parallel_dq_checks(dfs_and_rules):
    """Run DQ checks in parallel for multiple tables"""
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = []
        for df, table_name, rules in dfs_and_rules:
            future = executor.submit(dq.run_complete_dq_check, df, table_name, rules)
            futures.append((table_name, future))
        
        results = {}
        for table_name, future in futures:
            results[table_name] = future.result()
        
        return results
```

### 2. Sampling for Large Datasets

```python
def sample_large_dataset(df, sample_size=10000):
    """Sample large datasets for quality checks"""
    if len(df) > sample_size:
        return df.sample(n=sample_size, random_state=42)
    return df
```

---

## 📚 Best Practices

### 1. Rule Definition Guidelines

- **Start Simple**: Begin with basic completeness and uniqueness checks
- **Business Context**: Always involve business users in defining rules
- **Gradual Enhancement**: Add complexity over time
- **Documentation**: Document all rules with business rationale

### 2. Threshold Management

- **Environment-specific**: Different thresholds for dev/test/prod
- **Historical Baseline**: Use historical data to set realistic thresholds
- **Regular Review**: Review and adjust thresholds quarterly

### 3. Error Handling

- **Graceful Degradation**: Framework should not break ETL completely
- **Detailed Logging**: Log all issues with sufficient context
- **Recovery Mechanisms**: Provide ways to recover from quality issues

---

## 🔄 Future Enhancements

### 1. Machine Learning Integration

```python
# Anomaly detection using ML
def detect_data_anomalies(df, historical_data):
    """Use ML to detect data anomalies"""
    # Implement statistical outlier detection
    # Use historical patterns to identify anomalies
    pass
```

### 2. Real-time Quality Monitoring

```python
# Stream processing for real-time quality checks
def real_time_quality_check(data_stream):
    """Check quality of streaming data"""
    # Implement streaming quality checks
    pass
```

### 3. Advanced Visualization

- Interactive quality dashboards
- Trend analysis charts
- Heat maps for quality across dimensions
- Drill-down capabilities

---

*This framework provides a solid foundation for comprehensive data quality management in your ETL pipeline. Customize the rules and thresholds based on your specific business requirements and data characteristics.*
