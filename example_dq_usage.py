"""
Example usage of Enhanced Data Quality Framework
Ví dụ sử dụng Framework kiểm tra chất lượng dữ liệu nâng cao
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import sys
import os

# Add the parent directory to the path to import modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from staging_to_nds.data_quality.enhanced_dq_framework import DataQualityFramework

def create_sample_employee_data():
    """Create sample employee data for testing DQ framework"""
    np.random.seed(42)
    
    # Create sample data with some intentional quality issues
    data = {
        'employee_id': [
            'EMP0001', 'EMP0002', 'EMP0003', 'EMP0004', 'EMP0005',
            'EMP0006', 'EMP0007', 'EMP0008', 'EMP0009', 'EMP0010',
            'EMP0001',  # Duplicate ID (uniqueness issue)
            'INVALID',  # Invalid format (validity issue)
            None        # Missing ID (completeness issue)
        ],
        'full_name': [
            'Nguyễn Văn An', 'Trần Thị Bình', 'Lê Hoàng Cường', 'Phạm Thị Dung',
            'Hoàng Văn Em', 'Vũ Thị Phương', 'Đỗ Văn Giang', 'Ngô Thị Hạnh',
            'Bùi Văn Inh', 'Đinh Thị Khánh',
            'Duplicate Name',  # For duplicate testing
            'Invalid@Name#123',  # Invalid characters (validity issue)
            ''  # Empty name (completeness issue)
        ],
        'Email': [
            'an.nguyen@company.com', 'binh.tran@company.com', 'cuong.le@company.com',
            'dung.pham@company.com', 'em.hoang@company.com', 'phuong.vu@company.com',
            'giang.do@company.com', 'hanh.ngo@company.com', 'inh.bui@company.com',
            'khanh.dinh@company.com',
            'an.nguyen@company.com',  # Duplicate email (uniqueness issue)
            'invalid-email',  # Invalid format (validity issue)
            None  # Missing email (completeness issue)
        ],
        'PhoneNumber': [
            '+84901234567', '+84902345678', '+84903456789', '+84904567890',
            '+84905678901', '+84906789012', '+84907890123', '+84908901234',
            '+84909012345', '+84900123456',
            '123',  # Invalid format (validity issue)
            'not-a-phone',  # Invalid format (validity issue)
            None  # Missing phone (completeness issue)
        ],
        'HireDate': [
            datetime(2020, 1, 15), datetime(2019, 5, 20), datetime(2021, 3, 10),
            datetime(2018, 8, 5), datetime(2022, 1, 1), datetime(2020, 11, 15),
            datetime(2019, 7, 30), datetime(2021, 9, 5), datetime(2022, 4, 12),
            datetime(2020, 6, 25),
            datetime(2025, 1, 1),  # Future date (consistency issue)
            datetime(1900, 1, 1),  # Too old (timeliness issue)
            None  # Missing date (completeness issue)
        ],
        'Department': [
            'IT', 'HR', 'Finance', 'IT', 'Marketing', 'IT', 'HR', 'Finance',
            'IT', 'Marketing',
            'InvalidDept',  # Invalid department (business rule issue)
            'Unknown',  # Invalid department (business rule issue)
            None  # Missing department (completeness issue)
        ],
        'Salary': [
            75000, 65000, 80000, 70000, 60000, 85000, 72000, 68000, 90000, 63000,
            -5000,  # Negative salary (validity issue)
            1000000,  # Unreasonably high (business rule issue)
            None  # Missing salary (completeness issue)
        ],
        'StaffLevel': [
            'Senior', 'Junior', 'Lead', 'Senior', 'Junior', 'Lead', 'Senior',
            'Junior', 'Lead', 'Senior',
            'Invalid',  # Invalid level (validity issue)
            'Unknown',  # Invalid level (validity issue)
            None  # Missing level (completeness issue)
        ],
        'LastModifiedDate': [
            datetime.now() - timedelta(days=1),
            datetime.now() - timedelta(days=2),
            datetime.now() - timedelta(days=3),
            datetime.now() - timedelta(days=5),
            datetime.now() - timedelta(days=1),
            datetime.now() - timedelta(days=10),
            datetime.now() - timedelta(days=1),
            datetime.now() - timedelta(days=2),
            datetime.now() - timedelta(days=1),
            datetime.now() - timedelta(days=4),
            datetime.now() - timedelta(days=100),  # Too old (timeliness issue)
            datetime.now() - timedelta(days=200),  # Too old (timeliness issue)
            None  # Missing date (completeness issue)
        ]
    }
    
    return pd.DataFrame(data)

def define_employee_quality_rules():
    """Define comprehensive quality rules for employee data"""
    
    def validate_vietnamese_names(df):
        """Validate Vietnamese names"""
        vietnamese_pattern = r'^[a-zA-ZàáảãạăắằẳẵặâấầẩẫậèéẻẽẹêềếểễệìíỉĩịòóỏõọôốồổỗộơớờởỡợùúủũụưứừửữựỳýỷỹỵđĐ\s]+$'
        return df['full_name'].fillna('').str.match(vietnamese_pattern)
    
    def validate_department_staff_level(df):
        """Validate department and staff level combination"""
        valid_combinations = {
            'IT': ['Junior', 'Senior', 'Lead'],
            'HR': ['Junior', 'Senior'],
            'Finance': ['Junior', 'Senior', 'Lead'],
            'Marketing': ['Junior', 'Senior']
        }
        
        def check_combination(row):
            dept = row['Department']
            level = row['StaffLevel']
            if pd.isna(dept) or pd.isna(level):
                return True  # Skip null values
            return level in valid_combinations.get(dept, [])
        
        return df.apply(check_combination, axis=1)
    
    def validate_reasonable_salary(df):
        """Validate salary is within reasonable range"""
        return (df['Salary'] >= 20000) & (df['Salary'] <= 300000)
    
    def validate_hire_date_not_future(df):
        """Validate hire date is not in the future"""
        return df['HireDate'] <= datetime.now()
    
    rules = {
        # Completeness rules - required fields
        'required_fields': ['employee_id', 'full_name', 'Email', 'HireDate', 'Department'],
        
        # Uniqueness rules
        'unique_fields': ['employee_id', 'Email'],
        
        # Validity rules - format validation
        'validation_rules': {
            'Email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
            'employee_id': r'^EMP\d{4,}$',
            'PhoneNumber': r'^\+?[0-9\s\-\(\)]{10,15}$',
            'StaffLevel': r'^(Junior|Senior|Lead)$',
            'Department': r'^(IT|HR|Finance|Marketing)$'
        },
        
        # Consistency rules - cross-field validation
        'consistency_rules': {
            'hire_date_not_future': validate_hire_date_not_future
        },
        
        # Timeliness rules
        'timeliness_rules': {
            'HireDate': {
                'min_date': '1950-01-01',
                'future_allowed': False
            },
            'LastModifiedDate': {
                'max_age_days': 30,
                'future_allowed': True
            }
        },
        
        # Business rules - domain-specific validation
        'business_rules': {
            'valid_vietnamese_names': {
                'function': validate_vietnamese_names,
                'description': 'Employee names should contain only Vietnamese characters and spaces',
                'severity': 'MEDIUM',
                'threshold': 0
            },
            'valid_department_staff_level': {
                'function': validate_department_staff_level,
                'description': 'Staff level must be appropriate for department',
                'severity': 'HIGH',
                'threshold': 0
            },
            'reasonable_salary_range': {
                'function': validate_reasonable_salary,
                'description': 'Salary must be within reasonable range (20K-300K)',
                'severity': 'MEDIUM',
                'threshold': 0
            }
        },
        
        # Text fields for encoding validation
        'text_fields': ['full_name', 'Department']
    }
    
    return rules

def run_comprehensive_dq_example():
    """Run comprehensive data quality check example"""
    
    print("🔍 Enhanced Data Quality Framework - Example Usage")
    print("=" * 60)
    
    # Create sample data
    print("📊 Creating sample employee data with intentional quality issues...")
    employee_df = create_sample_employee_data()
    print(f"   - Total records: {len(employee_df)}")
    print(f"   - Columns: {', '.join(employee_df.columns)}")
    
    # Show sample data
    print("\n📋 Sample data (first 5 rows):")
    print(employee_df.head().to_string())
    
    # Define quality rules
    print("\n📏 Defining comprehensive quality rules...")
    employee_rules = define_employee_quality_rules()
    print(f"   - Required fields: {employee_rules['required_fields']}")
    print(f"   - Unique fields: {employee_rules['unique_fields']}")
    print(f"   - Validation rules: {len(employee_rules['validation_rules'])} rules")
    print(f"   - Business rules: {len(employee_rules['business_rules'])} rules")
    
    # Initialize DQ framework
    print("\n🔧 Initializing Data Quality Framework...")
    dq = DataQualityFramework()
    
    # Run comprehensive quality check
    print("\n🚀 Running comprehensive data quality check...")
    results = dq.run_complete_dq_check(employee_df, 'employee', employee_rules)
    
    # Display results
    print("\n" + "=" * 60)
    print("📊 DATA QUALITY RESULTS")
    print("=" * 60)
    
    print(f"📈 Overall Quality Score: {results['overall_score']:.2f}/100")
    print(f"📅 Check Timestamp: {results['timestamp']}")
    print(f"📊 Total Records Analyzed: {results['total_records']}")
    
    # Show detailed results for each check type
    for check_type, check_result in results['checks'].items():
        print(f"\n🔍 {check_type.upper()} CHECK:")
        print(f"   Status: {check_result['status']}")
        print(f"   Score: {check_result['score']:.2f}/100")
        
        if check_result['issues']:
            print(f"   Issues Found: {len(check_result['issues'])}")
            for i, issue in enumerate(check_result['issues'][:3], 1):  # Show first 3 issues
                print(f"   Issue {i}: {issue}")
            
            if len(check_result['issues']) > 3:
                print(f"   ... and {len(check_result['issues']) - 3} more issues")
        else:
            print("   ✅ No issues found")
    
    # Generate detailed report
    print("\n" + "=" * 60)
    print("📋 DETAILED QUALITY REPORT")
    print("=" * 60)
    
    detailed_report = dq.generate_dq_report(results)
    print(detailed_report)
    
    # Save results to file
    output_file = f"logs/dq_example_results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    print(f"\n💾 Saving detailed results to: {output_file}")
    
    try:
        dq.save_results_to_file(results, output_file)
        print("   ✅ Results saved successfully")
    except Exception as e:
        print(f"   ❌ Error saving results: {str(e)}")
    
    # Recommendations based on results
    print("\n" + "=" * 60)
    print("💡 RECOMMENDATIONS")
    print("=" * 60)
    
    if results['overall_score'] >= 95:
        print("🏆 EXCELLENT: Data quality is excellent! No immediate action required.")
    elif results['overall_score'] >= 85:
        print("✅ GOOD: Data quality is good. Minor improvements recommended.")
    elif results['overall_score'] >= 70:
        print("⚠️  FAIR: Data quality needs improvement. Address major issues.")
    elif results['overall_score'] >= 50:
        print("🔴 POOR: Data quality is poor. Immediate action required.")
    else:
        print("🚨 CRITICAL: Data quality is critical. Do not proceed with ETL.")
    
    # Specific recommendations
    high_priority_issues = []
    for check_type, check_result in results['checks'].items():
        for issue in check_result.get('issues', []):
            if issue.get('severity') == 'HIGH':
                high_priority_issues.append(f"{check_type}: {issue}")
    
    if high_priority_issues:
        print(f"\n🚨 HIGH PRIORITY ISSUES ({len(high_priority_issues)}):")
        for i, issue in enumerate(high_priority_issues[:5], 1):
            print(f"   {i}. {issue}")
    
    return results

def demonstrate_custom_business_rules():
    """Demonstrate how to create custom business rules"""
    
    print("\n" + "=" * 60)
    print("🎯 CUSTOM BUSINESS RULES DEMONSTRATION")
    print("=" * 60)
    
    # Create sample data for custom rules
    custom_data = pd.DataFrame({
        'employee_id': ['EMP0001', 'EMP0002', 'EMP0003'],
        'department': ['IT', 'HR', 'Finance'],
        'salary': [75000, 65000, 80000],
        'years_experience': [5, 3, 7],
        'performance_rating': [4.5, 3.8, 4.2]
    })
    
    # Define custom business rules
    def validate_salary_experience_ratio(df):
        """Salary should be reasonable based on experience"""
        min_salary_per_year = 8000
        return df['salary'] >= (df['years_experience'] * min_salary_per_year)
    
    def validate_performance_salary_alignment(df):
        """High performers should have competitive salaries"""
        return ~((df['performance_rating'] >= 4.0) & (df['salary'] < 60000))
    
    custom_rules = {
        'required_fields': ['employee_id', 'department', 'salary'],
        'business_rules': {
            'salary_experience_alignment': {
                'function': validate_salary_experience_ratio,
                'description': 'Salary should be at least 8K per year of experience',
                'severity': 'MEDIUM'
            },
            'performance_salary_alignment': {
                'function': validate_performance_salary_alignment,
                'description': 'High performers (4.0+) should earn at least 60K',
                'severity': 'HIGH'
            }
        }
    }
    
    print("📊 Sample data for custom rules:")
    print(custom_data.to_string())
    
    print("\n🔧 Running custom business rules...")
    dq = DataQualityFramework()
    custom_results = dq.run_complete_dq_check(custom_data, 'custom_employee', custom_rules)
    
    print(f"\n📈 Custom Rules Quality Score: {custom_results['overall_score']:.2f}/100")
    
    if custom_results['checks']['business_rules']['issues']:
        print("\n🚨 Business Rule Violations:")
        for issue in custom_results['checks']['business_rules']['issues']:
            print(f"   - {issue['rule_name']}: {issue['description']}")
            print(f"     Violations: {issue['violation_count']}")
    else:
        print("\n✅ All custom business rules passed!")

if __name__ == "__main__":
    try:
        # Ensure logs directory exists
        os.makedirs('logs', exist_ok=True)
        
        # Run main example
        results = run_comprehensive_dq_example()
        
        # Demonstrate custom business rules
        demonstrate_custom_business_rules()
        
        print("\n" + "=" * 60)
        print("🎉 DATA QUALITY FRAMEWORK EXAMPLE COMPLETED")
        print("=" * 60)
        print("📚 For more information, see:")
        print("   - ETL_Pipeline_Documentation.md")
        print("   - Data_Quality_Framework_Documentation.md")
        
    except Exception as e:
        print(f"❌ Error running DQ example: {str(e)}")
        import traceback
        traceback.print_exc()
