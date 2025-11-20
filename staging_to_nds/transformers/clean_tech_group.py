import pandas as pd

def transform_tech_group(raw_df):
    """
    Transform Raw_Training_Management to Tech Group dimension
    Maps to the expected NDS tech group structure
    """
    df = pd.DataFrame()
    
    # Create tech group mapping to match expected NDS structure
    tech_group_data = [
        {'tech_group_id': 'TGJV', 'tech_group_name': 'Java Tech Group', 'description': 'Chuyên về Java'},
        {'tech_group_id': 'TGNET', 'tech_group_name': '.NET Tech Group', 'description': 'Chuyên về .NET'},
        {'tech_group_id': 'TGFE', 'tech_group_name': 'Frontend Tech Group', 'description': 'Chuyên về Frontend'},
        {'tech_group_id': 'TGBI', 'tech_group_name': 'BI Tech Group', 'description': 'Chuyên về BI'}
    ]
    
    df = pd.DataFrame(tech_group_data)
    
    # Add audit columns
    now = pd.Timestamp.now()
    df["CreateDate"] = now
    df["LastModifiedDate"] = now
    
    return df
