"""
Enhanced Data Quality Framework for ETL Staging to NDS
Kiểm tra chất lượng dữ liệu toàn diện cho quá trình ETL
"""
import pandas as pd
import numpy as np
import logging
from datetime import datetime, timedelta
import re
from typing import Dict, List, Tuple, Any

class DataQualityFramework:
    """
    Framework kiểm tra chất lượng dữ liệu nâng cao
    """
    
    def __init__(self):
        self.dq_results = {}
        self.logger = logging.getLogger(__name__)
    
    def run_complete_dq_check(self, df: pd.DataFrame, table_name: str, rules: Dict) -> Dict:
        """
        Chạy kiểm tra chất lượng dữ liệu toàn diện
        """
        results = {
            'table_name': table_name,
            'timestamp': datetime.now(),
            'total_records': len(df),
            'checks': {}
        }
        
        # 1. Completeness Check (Tính đầy đủ)
        results['checks']['completeness'] = self.check_completeness(df, rules.get('required_fields', []))
        
        # 2. Uniqueness Check (Tính duy nhất)
        results['checks']['uniqueness'] = self.check_uniqueness(df, rules.get('unique_fields', []))
        
        # 3. Validity Check (Tính hợp lệ)
        results['checks']['validity'] = self.check_validity(df, rules.get('validation_rules', {}))
        
        # 4. Consistency Check (Tính nhất quán)
        results['checks']['consistency'] = self.check_consistency(df, rules.get('consistency_rules', {}))
        
        # 5. Timeliness Check (Tính kịp thời)
        results['checks']['timeliness'] = self.check_timeliness(df, rules.get('timeliness_rules', {}))
        
        # 6. Business Rules Check (Quy tắc nghiệp vụ)
        results['checks']['business_rules'] = self.check_business_rules(df, rules.get('business_rules', {}))
        
        # 7. Unicode/Encoding Check (Kiểm tra Unicode)
        results['checks']['encoding'] = self.check_encoding(df, rules.get('text_fields', []))
        
        # Tính điểm chất lượng tổng thể
        results['overall_score'] = self.calculate_overall_score(results['checks'])
        
        return results
    
    def check_completeness(self, df: pd.DataFrame, required_fields: List[str]) -> Dict:
        """
        Kiểm tra tính đầy đủ của dữ liệu
        """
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
                        'severity': 'HIGH' if null_percentage > 10 else 'MEDIUM' if null_percentage > 5 else 'LOW'
                    }
                    completeness_results['issues'].append(issue)
                    
                    if null_percentage > 10:
                        completeness_results['status'] = 'FAIL'
                    elif completeness_results['status'] != 'FAIL':
                        completeness_results['status'] = 'WARNING'
        
        # Tính điểm completeness
        if completeness_results['issues']:
            total_null_percentage = sum([issue['null_percentage'] for issue in completeness_results['issues']])
            completeness_results['score'] = max(0, 100 - total_null_percentage)
        
        return completeness_results
    
    def check_uniqueness(self, df: pd.DataFrame, unique_fields: List[str]) -> Dict:
        """
        Kiểm tra tính duy nhất của dữ liệu
        """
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
                    issue = {
                        'field': field,
                        'duplicate_count': duplicate_count,
                        'duplicate_percentage': round(duplicate_percentage, 2),
                        'severity': 'HIGH' if duplicate_percentage > 5 else 'MEDIUM'
                    }
                    uniqueness_results['issues'].append(issue)
                    uniqueness_results['status'] = 'FAIL' if duplicate_percentage > 5 else 'WARNING'
        
        # Tính điểm uniqueness
        if uniqueness_results['issues']:
            avg_duplicate_percentage = sum([issue['duplicate_percentage'] for issue in uniqueness_results['issues']]) / len(uniqueness_results['issues'])
            uniqueness_results['score'] = max(0, 100 - avg_duplicate_percentage)
        
        return uniqueness_results
    
    def check_validity(self, df: pd.DataFrame, validation_rules: Dict) -> Dict:
        """
        Kiểm tra tính hợp lệ của dữ liệu theo các quy tắc
        """
        validity_results = {
            'status': 'PASS',
            'score': 100.0,
            'issues': []
        }
        
        for field, rules in validation_rules.items():
            if field not in df.columns:
                continue
                
            field_data = df[field].dropna()
            
            # Email validation
            if rules.get('format') == 'email':
                email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
                invalid_emails = field_data[~field_data.str.match(email_pattern, na=False)]
                if len(invalid_emails) > 0:
                    validity_results['issues'].append({
                        'field': field,
                        'rule': 'email_format',
                        'invalid_count': len(invalid_emails),
                        'severity': 'HIGH'
                    })
            
            # Date validation
            if rules.get('format') == 'date':
                try:
                    pd.to_datetime(field_data, errors='coerce')
                except:
                    validity_results['issues'].append({
                        'field': field,
                        'rule': 'date_format',
                        'severity': 'HIGH'
                    })
            
            # Length validation
            if 'max_length' in rules:
                max_length = rules['max_length']
                long_values = field_data[field_data.str.len() > max_length]
                if len(long_values) > 0:
                    validity_results['issues'].append({
                        'field': field,
                        'rule': 'max_length',
                        'invalid_count': len(long_values),
                        'max_length': max_length,
                        'severity': 'MEDIUM'
                    })
            
            # Range validation for numeric fields
            if 'min_value' in rules or 'max_value' in rules:
                if pd.api.types.is_numeric_dtype(field_data):
                    min_val = rules.get('min_value')
                    max_val = rules.get('max_value')
                    
                    if min_val is not None:
                        invalid_min = field_data[field_data < min_val]
                        if len(invalid_min) > 0:
                            validity_results['issues'].append({
                                'field': field,
                                'rule': 'min_value',
                                'invalid_count': len(invalid_min),
                                'min_value': min_val,
                                'severity': 'HIGH'
                            })
                    
                    if max_val is not None:
                        invalid_max = field_data[field_data > max_val]
                        if len(invalid_max) > 0:
                            validity_results['issues'].append({
                                'field': field,
                                'rule': 'max_value',
                                'invalid_count': len(invalid_max),
                                'max_value': max_val,
                                'severity': 'HIGH'
                            })
        
        # Tính điểm validity
        if validity_results['issues']:
            high_severity_count = len([issue for issue in validity_results['issues'] if issue['severity'] == 'HIGH'])
            if high_severity_count > 0:
                validity_results['status'] = 'FAIL'
                validity_results['score'] = max(0, 100 - (high_severity_count * 20))
            else:
                validity_results['status'] = 'WARNING'
                validity_results['score'] = 80
        
        return validity_results
    
    def check_consistency(self, df: pd.DataFrame, consistency_rules: Dict) -> Dict:
        """
        Kiểm tra tính nhất quán của dữ liệu
        """
        consistency_results = {
            'status': 'PASS',
            'score': 100.0,
            'issues': []
        }
        
        # Kiểm tra consistency giữa các trường
        for rule_name, rule_config in consistency_rules.items():
            if rule_config['type'] == 'field_relationship':
                field1 = rule_config['field1']
                field2 = rule_config['field2']
                relationship = rule_config['relationship']
                
                if field1 in df.columns and field2 in df.columns:
                    if relationship == 'email_matches_id':
                        # Kiểm tra email có khớp với employee_id không
                        mismatched = df[~df[field2].str.contains(df[field1].str.lower(), na=False)]
                        if len(mismatched) > 0:
                            consistency_results['issues'].append({
                                'rule': rule_name,
                                'field1': field1,
                                'field2': field2,
                                'mismatched_count': len(mismatched),
                                'severity': 'MEDIUM'
                            })
        
        # Tính điểm consistency
        if consistency_results['issues']:
            consistency_results['status'] = 'WARNING'
            consistency_results['score'] = 80
        
        return consistency_results
    
    def check_timeliness(self, df: pd.DataFrame, timeliness_rules: Dict) -> Dict:
        """
        Kiểm tra tính kịp thời của dữ liệu
        """
        timeliness_results = {
            'status': 'PASS',
            'score': 100.0,
            'issues': []
        }
        
        for field, rules in timeliness_rules.items():
            if field in df.columns:
                try:
                    date_field = pd.to_datetime(df[field], errors='coerce')
                    current_time = datetime.now()
                    
                    # Kiểm tra dữ liệu quá cũ
                    if 'max_age_days' in rules:
                        max_age = timedelta(days=rules['max_age_days'])
                        old_data = date_field[date_field < (current_time - max_age)]
                        if len(old_data.dropna()) > 0:
                            timeliness_results['issues'].append({
                                'field': field,
                                'rule': 'max_age',
                                'old_records_count': len(old_data.dropna()),
                                'max_age_days': rules['max_age_days'],
                                'severity': 'MEDIUM'
                            })
                    
                    # Kiểm tra dữ liệu trong tương lai
                    future_data = date_field[date_field > current_time]
                    if len(future_data.dropna()) > 0:
                        timeliness_results['issues'].append({
                            'field': field,
                            'rule': 'future_date',
                            'future_records_count': len(future_data.dropna()),
                            'severity': 'HIGH'
                        })
                        
                except Exception as e:
                    timeliness_results['issues'].append({
                        'field': field,
                        'rule': 'date_parsing',
                        'error': str(e),
                        'severity': 'HIGH'
                    })
        
        # Tính điểm timeliness
        if timeliness_results['issues']:
            high_severity_count = len([issue for issue in timeliness_results['issues'] if issue['severity'] == 'HIGH'])
            if high_severity_count > 0:
                timeliness_results['status'] = 'FAIL'
                timeliness_results['score'] = max(0, 100 - (high_severity_count * 15))
            else:
                timeliness_results['status'] = 'WARNING'
                timeliness_results['score'] = 85
        
        return timeliness_results
    
    def check_business_rules(self, df: pd.DataFrame, business_rules: Dict) -> Dict:
        """
        Kiểm tra các quy tắc nghiệp vụ
        """
        business_results = {
            'status': 'PASS',
            'score': 100.0,
            'issues': []
        }
        
        # Ví dụ các quy tắc nghiệp vụ cho HR system
        
        # Rule 1: HireDate không được sau ngày hiện tại
        if 'HireDate' in df.columns:
            future_hire_dates = df[pd.to_datetime(df['HireDate'], errors='coerce') > datetime.now()]
            if len(future_hire_dates) > 0:
                business_results['issues'].append({
                    'rule': 'hire_date_future',
                    'description': 'HireDate không được là ngày trong tương lai',
                    'violation_count': len(future_hire_dates),
                    'severity': 'HIGH'
                })
        
        # Rule 2: Email phải duy nhất
        if 'Email' in df.columns:
            duplicate_emails = df[df.duplicated(subset=['Email'], keep=False)]
            if len(duplicate_emails) > 0:
                business_results['issues'].append({
                    'rule': 'unique_email',
                    'description': 'Email phải là duy nhất',
                    'violation_count': len(duplicate_emails),
                    'severity': 'HIGH'
                })
        
        # Rule 3: Employee_id phải theo format NV###
        if 'employee_id' in df.columns:
            invalid_employee_ids = df[~df['employee_id'].str.match(r'^NV\d{3}$', na=False)]
            if len(invalid_employee_ids) > 0:
                business_results['issues'].append({
                    'rule': 'employee_id_format',
                    'description': 'Employee ID phải theo format NV### (ví dụ: NV001)',
                    'violation_count': len(invalid_employee_ids),
                    'severity': 'HIGH'
                })
        
        # Tính điểm business rules
        if business_results['issues']:
            high_severity_count = len([issue for issue in business_results['issues'] if issue['severity'] == 'HIGH'])
            if high_severity_count > 0:
                business_results['status'] = 'FAIL'
                business_results['score'] = max(0, 100 - (high_severity_count * 25))
            else:
                business_results['status'] = 'WARNING'
                business_results['score'] = 75
        
        return business_results
    
    def check_encoding(self, df: pd.DataFrame, text_fields: List[str]) -> Dict:
        """
        Kiểm tra encoding và Unicode cho tiếng Việt
        """
        encoding_results = {
            'status': 'PASS',
            'score': 100.0,
            'issues': []
        }
        
        vietnamese_chars = 'àáãạảăắằẳẵặâấầẩẫậèéẹẻẽêềếểễệđìíĩỉịòóõọỏôốồổỗộơớờởỡợùúũụủưứừửữựỳýỵỷỹ'
        vietnamese_chars += vietnamese_chars.upper()
        
        for field in text_fields:
            if field in df.columns:
                text_data = df[field].dropna().astype(str)
                
                # Kiểm tra ký tự lạ (question marks, boxes)
                question_mark_count = text_data.str.count('\?').sum()
                if question_mark_count > len(text_data) * 0.1:  # Nhiều hơn 10% records có dấu ?
                    encoding_results['issues'].append({
                        'field': field,
                        'issue': 'question_marks',
                        'description': 'Phát hiện nhiều dấu ? có thể do lỗi encoding',
                        'affected_percentage': round((question_mark_count / len(text_data)) * 100, 2),
                        'severity': 'HIGH'
                    })
                
                # Kiểm tra có ký tự tiếng Việt hay không
                has_vietnamese = text_data.str.contains(f'[{vietnamese_chars}]', regex=True).any()
                if has_vietnamese:
                    # Kiểm tra encoding có đúng không
                    corrupted_vietnamese = text_data.str.contains(r'[^\x00-\x7F].*\?', regex=True).sum()
                    if corrupted_vietnamese > 0:
                        encoding_results['issues'].append({
                            'field': field,
                            'issue': 'corrupted_vietnamese',
                            'description': 'Ký tự tiếng Việt bị lỗi encoding',
                            'affected_count': corrupted_vietnamese,
                            'severity': 'HIGH'
                        })
        
        # Tính điểm encoding
        if encoding_results['issues']:
            high_severity_count = len([issue for issue in encoding_results['issues'] if issue['severity'] == 'HIGH'])
            if high_severity_count > 0:
                encoding_results['status'] = 'FAIL'
                encoding_results['score'] = max(0, 100 - (high_severity_count * 30))
            else:
                encoding_results['status'] = 'WARNING'
                encoding_results['score'] = 70
        
        return encoding_results
    
    def calculate_overall_score(self, checks: Dict) -> float:
        """
        Tính điểm chất lượng dữ liệu tổng thể
        """
        weights = {
            'completeness': 0.25,
            'uniqueness': 0.20,
            'validity': 0.20,
            'consistency': 0.15,
            'timeliness': 0.10,
            'business_rules': 0.20,
            'encoding': 0.10
        }
        
        total_score = 0
        total_weight = 0
        
        for check_name, weight in weights.items():
            if check_name in checks:
                total_score += checks[check_name]['score'] * weight
                total_weight += weight
        
        return round(total_score / total_weight if total_weight > 0 else 0, 2)
    
    def generate_dq_report(self, results: Dict) -> str:
        """
        Tạo báo cáo chất lượng dữ liệu
        """
        report = f"""
╔══════════════════════════════════════════════════════════════════╗
║                    DATA QUALITY REPORT                          ║
╠══════════════════════════════════════════════════════════════════╣
║ Table: {results['table_name']}                                  
║ Timestamp: {results['timestamp']}                               
║ Total Records: {results['total_records']:,}                     
║ Overall Score: {results['overall_score']}/100                   
╚══════════════════════════════════════════════════════════════════╝

"""
        
        for check_name, check_result in results['checks'].items():
            status_emoji = "✅" if check_result['status'] == 'PASS' else "⚠️" if check_result['status'] == 'WARNING' else "❌"
            report += f"\n{status_emoji} {check_name.upper()}: {check_result['status']} (Score: {check_result['score']}/100)\n"
            
            if check_result['issues']:
                for issue in check_result['issues']:
                    severity_emoji = "🔴" if issue['severity'] == 'HIGH' else "🟡" if issue['severity'] == 'MEDIUM' else "🟢"
                    report += f"  {severity_emoji} {issue}\n"
        
        return report
    
    def save_dq_results(self, results: Dict, file_path: str = None):
        """
        Lưu kết quả Data Quality vào file
        """
        if file_path is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            file_path = f"logs/dq_report_{results['table_name']}_{timestamp}.json"
        
        import json
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(results, f, indent=2, ensure_ascii=False, default=str)
        
        print(f"📄 Data Quality report saved to: {file_path}")


# Cấu hình Data Quality Rules cho từng bảng
DQ_RULES = {
    'employee': {
        'required_fields': ['employee_id', 'full_name', 'Email', 'HireDate'],
        'unique_fields': ['employee_id', 'Email'],
        'validation_rules': {
            'Email': {'format': 'email', 'max_length': 255},
            'employee_id': {'format': 'pattern', 'pattern': r'^NV\d{3}$'},
            'HireDate': {'format': 'date'},
            'full_name': {'max_length': 255}
        },
        'consistency_rules': {
            'email_id_match': {
                'type': 'field_relationship',
                'field1': 'employee_id',
                'field2': 'Email',
                'relationship': 'email_matches_id'
            }
        },
        'timeliness_rules': {
            'HireDate': {'max_age_days': 3650},  # 10 năm
            'CreateDate': {'max_age_days': 1},
            'LastModifiedDate': {'max_age_days': 1}
        },
        'business_rules': {
            'hire_date_future': True,
            'unique_email': True,
            'employee_id_format': True
        },
        'text_fields': ['full_name', 'Email', 'role']
    },
    'bu': {
        'required_fields': ['bu_id', 'bu_name'],
        'unique_fields': ['bu_id'],
        'validation_rules': {
            'bu_id': {'format': 'pattern', 'pattern': r'^BU\d{2}$'},
            'bu_name': {'max_length': 255}
        },
        'text_fields': ['bu_name', 'description']
    },
    'staff_level': {
        'required_fields': ['staff_level_id', 'staff_level_name'],
        'unique_fields': ['staff_level_id'],
        'validation_rules': {
            'staff_level_name': {'max_length': 255}
        },
        'text_fields': ['staff_level_name', 'description']
    },
    'tech_group': {
        'required_fields': ['tech_group_id', 'tech_group_name'],
        'unique_fields': ['tech_group_id'],
        'validation_rules': {
            'tech_group_id': {'format': 'pattern', 'pattern': r'^TG[A-Z]+$'},
            'tech_group_name': {'max_length': 255}
        },
        'text_fields': ['tech_group_name', 'description']
    },
    'skill': {
        'required_fields': ['skill_id', 'skill_name'],
        'unique_fields': ['skill_id'],
        'validation_rules': {
            'skill_id': {'format': 'pattern', 'pattern': r'^SK_[A-Z]+$'},
            'skill_name': {'max_length': 255}
        },
        'text_fields': ['skill_name']
    }
}
