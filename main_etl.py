from sqlalchemy import create_engine
from config.db_config import STAGING_DB, NDS_DB
from staging_to_nds.extractors.staging_extract import extract_staging_data
from staging_to_nds.transformers.clean_employee import transform_employee
from staging_to_nds.transformers.clean_bu import transform_bu
from staging_to_nds.transformers.clean_staff_level import transform_staff_level
from staging_to_nds.transformers.clean_tech_group import transform_tech_group
from staging_to_nds.transformers.clean_skill_level_reference import transform_skill_level_reference
from staging_to_nds.transformers.clean_skill import transform_skill
from staging_to_nds.loaders.nds_load import load_to_nds
from staging_to_nds.data_quality.dq_checks import check_quality
import logging
import pandas as pd

logging.basicConfig(filename='logs/etl.log', level=logging.INFO, format='%(asctime)s %(message)s')

def main():
    stg_engine = create_engine(STAGING_DB)
    nds_engine = create_engine(NDS_DB)

    db_check = pd.read_sql("SELECT DB_NAME() AS current_db", stg_engine)
    print("🔍 Đang kết nối tới database:", db_check.iloc[0]['current_db'])
    tables = pd.read_sql("""
    SELECT TABLE_SCHEMA, TABLE_NAME 
    FROM INFORMATION_SCHEMA.TABLES 
    WHERE TABLE_TYPE = 'BASE TABLE'
    """, stg_engine)

    print("📋 Các bảng thực tế trong StagingDB:")
    print(tables)

    employee_df, bu_df, staff_level_df, tech_group_df = extract_staging_data(stg_engine)
    
    # Check raw data columns
    print("📊 Raw employee data columns:", employee_df.columns.tolist())
    print("📊 Raw employee data sample:")
    print(employee_df[["Col1_Personnel", "Col2_Department"]].head(5))

    employee_df, employee_mapping = transform_employee(employee_df)
    bu_df = transform_bu(bu_df)
    staff_level_df = transform_staff_level(staff_level_df)
    tech_group_df = transform_tech_group(tech_group_df)
    skill_level_ref_df = transform_skill_level_reference(staff_level_df)  # Pass any df, not used
    skill_df = transform_skill(staff_level_df)  # Use skillset data

    print("📊 Transformed employee data:")
    print(employee_df[["employee_id", "full_name", "Email"]].head(5))

    # Data Quality Checks
    print("\n🔍 Running Data Quality Checks...")
    
    # Check BU data quality
    dq_passed, issue_col = check_quality(bu_df, ['bu_id', 'bu_name'])
    if not dq_passed:
        logging.error(f"Data Quality Issue in BU: Missing data in {issue_col}")
        return
    
    # Check Staff Level data quality
    dq_passed, issue_col = check_quality(staff_level_df, ['staff_level_id', 'staff_level_name'])
    if not dq_passed:
        logging.error(f"Data Quality Issue in Staff Level: Missing data in {issue_col}")
        return
    
    # Check Tech Group data quality
    dq_passed, issue_col = check_quality(tech_group_df, ['tech_group_id', 'tech_group_name'])
    if not dq_passed:
        logging.error(f"Data Quality Issue in Tech Group: Missing data in {issue_col}")
        return
    
    # Check Skill data quality
    dq_passed, issue_col = check_quality(skill_df, ['skill_id', 'skill_name'])
    if not dq_passed:
        logging.error(f"Data Quality Issue in Skill: Missing data in {issue_col}")
        return

    # Data Quality Check for employee
    dq_passed, issue_col = check_quality(employee_df, ['employee_id', 'full_name', 'HireDate'])
    if not dq_passed:
        logging.error(f"Data Quality Issue in employee: Missing data in {issue_col}")
        return

    print("✅ All data quality checks passed!")

    # Load dimension tables first (reference data)
    print("\n📤 Loading dimension tables...")
    
    # Load skill level reference first (no dependencies)
    load_to_nds(skill_level_ref_df, 'SkillLevelReference', nds_engine)
    logging.info(f"Loaded {len(skill_level_ref_df)} SkillLevelReference records")
    
    load_to_nds(bu_df, 'bu', nds_engine)
    logging.info(f"Loaded {len(bu_df)} BU records")
    
    load_to_nds(staff_level_df, 'staff_level', nds_engine)
    logging.info(f"Loaded {len(staff_level_df)} Staff Level records")
    
    load_to_nds(tech_group_df, 'tech_group', nds_engine)
    logging.info(f"Loaded {len(tech_group_df)} Tech Group records")
    
    load_to_nds(skill_df, 'skill', nds_engine)
    logging.info(f"Loaded {len(skill_df)} Skill records")

    # Update employee foreign keys
    print("\n🔗 Updating employee foreign keys...")
    update_employee_foreign_keys(employee_df, employee_mapping, nds_engine)

    # Load fact table (employee)
    print("\n📤 Loading employee data...")
    load_to_nds(employee_df, 'employee', nds_engine)
    logging.info(f"Loaded {len(employee_df)} Employee records")

    print("✅ ETL Process completed successfully!")
    logging.info("ETL Process completed successfully")

def update_employee_foreign_keys(employee_df, employee_mapping, nds_engine):
    """
    Update employee foreign keys by looking up dimension table keys
    """
    try:
        # Get BU keys
        bu_lookup = pd.read_sql("SELECT BUKey, bu_id FROM bu", nds_engine)
        bu_dict = dict(zip(bu_lookup['bu_id'], bu_lookup['BUKey']))
        
        # Get Staff Level keys
        staff_lookup = pd.read_sql("SELECT StaffLevelKey, staff_level_id FROM staff_level", nds_engine)
        staff_dict = dict(zip(staff_lookup['staff_level_id'], staff_lookup['StaffLevelKey']))
        
        # Get Tech Group keys
        tech_lookup = pd.read_sql("SELECT TechGroupKey, tech_group_id FROM tech_group", nds_engine)
        tech_dict = dict(zip(tech_lookup['tech_group_id'], tech_lookup['TechGroupKey']))
        
        # Update the employee dataframe
        for idx, row in employee_mapping.iterrows():
            employee_id = row['employee_id']
            bu_id = row['bu_id_ref']
            staff_level_id = row['staff_level_id_ref']
            tech_group_id = row['tech_group_id_ref']
            
            # Find the corresponding row in employee_df
            emp_idx = employee_df[employee_df['employee_id'] == employee_id].index
            if len(emp_idx) > 0:
                employee_df.loc[emp_idx[0], 'BUKey'] = bu_dict.get(bu_id)
                employee_df.loc[emp_idx[0], 'StaffLevelKey'] = staff_dict.get(staff_level_id)
                employee_df.loc[emp_idx[0], 'TechGroupKey'] = tech_dict.get(tech_group_id)
        
        print("✅ Employee foreign keys updated successfully!")
        
    except Exception as e:
        print(f"❌ Error updating employee foreign keys: {str(e)}")
        logging.error(f"Error updating employee foreign keys: {str(e)}")
        raise

if __name__ == '__main__':
    main()
