import pandas as pd

def transform_employee(raw_df, nds_engine=None):
    """
    Transform Raw_Resource_Planning to Employee dimension
    Maps resource planning data to employee records with proper foreign key mapping
    """
    df = pd.DataFrame()
    
    # Generate unique employee IDs with proper format
    df["employee_id"] = "NV" + raw_df["RowID"].astype(str).str.zfill(3)
    df["full_name"] = raw_df["Col1_Personnel"]
    
    # Map roles from Col2_Department to determine BU, StaffLevel, TechGroup
    def map_bu_from_role(role):
        role_lower = str(role).lower()
        if any(x in role_lower for x in ['data science', 'bi', 'analytics']):
            return 'BU03'  # Consulting Services
        elif any(x in role_lower for x in ['embedded', 'cloud', 'iot']):
            return 'BU02'  # Development Unit 2 (.NET)
        else:
            return 'BU01'  # Development Unit 1 (Java)
    
    def map_staff_level_from_role(role):
        role_lower = str(role).lower()
        if any(x in role_lower for x in ['management', 'manager', 'pm']):
            return 'M2'  # Project Manager
        elif any(x in role_lower for x in ['senior', 'lead']):
            return 'L3'  # Senior Developer
        else:
            return 'L1'  # Junior Developer
    
    def map_tech_group_from_role(role):
        role_lower = str(role).lower()
        if any(x in role_lower for x in ['data science', 'bi', 'analytics']):
            return 'TGBI'  # BI Tech Group
        elif any(x in role_lower for x in ['embedded', 'system']):
            return 'TGNET'  # .NET Tech Group (for embedded systems)
        elif any(x in role_lower for x in ['full-stack', 'frontend']):
            return 'TGFE'  # Frontend Tech Group
        else:
            return 'TGJV'  # Java Tech Group (default)
    
    # Map the dimension keys
    df["bu_id_ref"] = raw_df["Col2_Department"].apply(map_bu_from_role)
    df["staff_level_id_ref"] = raw_df["Col2_Department"].apply(map_staff_level_from_role)
    df["tech_group_id_ref"] = raw_df["Col2_Department"].apply(map_tech_group_from_role)
    
    # Set BUKey, StaffLevelKey, TechGroupKey to None initially
    # These will be updated after dimension tables are loaded
    df["BUKey"] = None
    df["StaffLevelKey"] = None
    df["TechGroupKey"] = None
    
    # Set role from Col2_Department
    df["role"] = raw_df["Col2_Department"]
    
    # Generate unique emails
    df["Email"] = df.apply(lambda row: f"{row['employee_id'].lower()}@example.com", axis=1)
    
    # Use load timestamp as hire date
    df["HireDate"] = pd.to_datetime(raw_df["LoadTimestamp"], errors="coerce")
    
    # Set default values
    df["PhoneNumber"] = None
    df["TerminationDate"] = None
    df["IsActive"] = True
    
    # Audit columns - set default values, but loader will handle proper logic
    now = pd.Timestamp.now()
    df["CreateDate"] = now  # Default for new records, will be preserved for existing ones in loader
    df["LastModifiedDate"] = now  # Will always be updated to current time in loader

    # Order columns correctly (without the _ref columns in final output)
    df_final = df[[
        "employee_id", "full_name", "BUKey", "StaffLevelKey", "TechGroupKey",
        "role", "Email", "PhoneNumber", "HireDate", "TerminationDate",
        "IsActive", "CreateDate", "LastModifiedDate"
    ]]

    return df_final, df[["employee_id", "bu_id_ref", "staff_level_id_ref", "tech_group_id_ref"]]
