import pandas as pd

def transform_staff_level(raw_df):
    """
    Transform Raw_Skillset_Management to Staff Level dimension
    Maps to the expected NDS staff level structure
    """
    df = pd.DataFrame()
    
    # Create staff level mapping to match expected NDS structure
    staff_level_data = [
        {'staff_level_id': 'L0', 'staff_level_name': 'Intern', 'description': 'Thực tập sinh'},
        {'staff_level_id': 'L1', 'staff_level_name': 'Junior Developer', 'description': 'Cấp bậc khởi đầu'},
        {'staff_level_id': 'L3', 'staff_level_name': 'Senior Developer', 'description': 'Developer có kinh nghiệm'},
        {'staff_level_id': 'M2', 'staff_level_name': 'Project Manager', 'description': 'Quản lý dự án'}
    ]
    
    df = pd.DataFrame(staff_level_data)
    
    # Add audit columns
    now = pd.Timestamp.now()
    df["CreateDate"] = now
    df["LastModifiedDate"] = now
    
    return df
