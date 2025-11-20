import pandas as pd
def extract_staging_data(engine):
    employee_df = pd.read_sql("SELECT * FROM dbo.Raw_Resource_Planning", engine)
    bu_df = pd.read_sql("SELECT * FROM dbo.Raw_Project_Info", engine)
    staff_level_df = pd.read_sql("SELECT * FROM dbo.Raw_Skillset_Management", engine)
    tech_group_df = pd.read_sql("SELECT * FROM dbo.Raw_Training_Management", engine)
    return employee_df, bu_df, staff_level_df, tech_group_df
