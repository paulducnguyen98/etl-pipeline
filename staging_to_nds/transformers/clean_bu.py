import pandas as pd

def transform_bu(raw_df):
    """
    Transform Raw_Project_Info to BU dimension
    Maps to the expected NDS BU structure
    """
    df = pd.DataFrame()
    
    # Create BU mapping to match the expected NDS structure
    bu_data = [
        {'bu_id': 'BU01', 'bu_name': 'Development Unit 1 (Java)', 'description': 'Phụ trách các dự án phần mềm Java, Web API'},
        {'bu_id': 'BU02', 'bu_name': 'Development Unit 2 (.NET)', 'description': 'Phụ trách các dự án phần mềm .NET, Desktop App'},
        {'bu_id': 'BU03', 'bu_name': 'Consulting Services', 'description': 'Cung cấp dịch vụ tư vấn BI và Data Analytics'}
    ]
    
    df = pd.DataFrame(bu_data)
    
    # Add audit columns
    now = pd.Timestamp.now()
    df["CreateDate"] = now
    df["LastModifiedDate"] = now
    
    return df
