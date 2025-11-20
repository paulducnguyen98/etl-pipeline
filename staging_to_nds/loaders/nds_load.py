import logging
import pandas as pd
from sqlalchemy import text
from sqlalchemy.types import NVARCHAR, INTEGER, DATETIME, BOOLEAN

def get_table_dtypes(table_name):
    """
    Get proper data types for each table to ensure Unicode handling
    """
    dtypes = {}
    
    if table_name == 'employee':
        dtypes = {
            'employee_id': NVARCHAR(50),
            'full_name': NVARCHAR(255),
            'role': NVARCHAR(255),
            'Email': NVARCHAR(255),
            'PhoneNumber': NVARCHAR(50)
        }
    elif table_name == 'bu':
        dtypes = {
            'bu_id': NVARCHAR(50),
            'bu_name': NVARCHAR(255),
            'description': NVARCHAR(500)
        }
    elif table_name == 'staff_level':
        dtypes = {
            'staff_level_id': NVARCHAR(50),
            'staff_level_name': NVARCHAR(255),
            'description': NVARCHAR(500)
        }
    elif table_name == 'tech_group':
        dtypes = {
            'tech_group_id': NVARCHAR(50),
            'tech_group_name': NVARCHAR(255),
            'description': NVARCHAR(500)
        }
    elif table_name == 'skill':
        dtypes = {
            'skill_id': NVARCHAR(50),
            'skill_name': NVARCHAR(255),
            'skill_type': NVARCHAR(100)
        }
    elif table_name == 'SkillLevelReference':
        dtypes = {
            'SkillLevelName': NVARCHAR(50)
        }
    
    return dtypes

def load_to_nds(df, table_name, engine):
    """
    Load DataFrame to NDS table with upsert capability
    Handles foreign key dependencies properly to avoid constraint violations
    """
    try:
        # Tables that can be safely deleted/replaced (no child dependencies)
        safe_delete_tables = ['SkillLevelReference']
        
        # Tables with child dependencies - need special handling (INSERT IF NOT EXISTS)
        dependent_tables = ['bu', 'staff_level', 'tech_group', 'skill']
        
        if table_name in safe_delete_tables:
            # For dimension tables without child dependencies
            with engine.begin() as connection:
                connection.execute(text(f"DELETE FROM {table_name}"))
                dtypes = get_table_dtypes(table_name)
                df.to_sql(table_name, connection, if_exists='append', index=False, dtype=dtypes)
            logging.info(f"Successfully loaded {len(df)} records to {table_name} table (deleted and inserted)")
            print(f"✅ Loaded {len(df)} records to {table_name} (replaced)")
            
        elif table_name in dependent_tables:
            # For tables with child dependencies, use INSERT IF NOT EXISTS approach
            with engine.begin() as connection:
                print(f"🔄 {table_name} table has dependencies, checking for existing records...")
                
                # Get the ID column name based on table
                id_column = f"{table_name}_id" if table_name != 'skill' else 'skill_id'
                
                # Check which records already exist and get their CreateDate if applicable
                if table_name in ['bu', 'staff_level', 'tech_group']:
                    existing_query = f"SELECT {id_column}, CreateDate FROM {table_name}"
                    existing_records = pd.read_sql(existing_query, connection)
                    existing_ids = set(existing_records[id_column].tolist()) if not existing_records.empty else set()
                    
                    # Filter out records that already exist
                    new_records = df[~df[id_column].isin(existing_ids)]
                    
                    if not new_records.empty:
                        # For new records, use current timestamp for CreateDate
                        now = pd.Timestamp.now()
                        new_records = new_records.copy()
                        new_records['CreateDate'] = now
                        new_records['LastModifiedDate'] = now
                        
                        # Insert only new records with proper Unicode handling
                        dtypes = get_table_dtypes(table_name)
                        new_records.to_sql(table_name, connection, if_exists='append', index=False, dtype=dtypes)
                        logging.info(f"Successfully inserted {len(new_records)} new {table_name} records")
                        print(f"✅ Inserted {len(new_records)} new {table_name} records")
                    else:
                        # If no new records, update LastModifiedDate of existing records if needed
                        now = pd.Timestamp.now()
                        ids_list = df[id_column].tolist()
                        placeholders = ', '.join([f"'{id_val}'" for id_val in ids_list])
                        update_sql = f"UPDATE {table_name} SET LastModifiedDate = '{now}' WHERE {id_column} IN ({placeholders})"
                        connection.execute(text(update_sql))
                        logging.info(f"Updated LastModifiedDate for {len(df)} existing {table_name} records")
                        print(f"✅ All {len(df)} {table_name} records already exist - updated LastModifiedDate")
                else:
                    # For skill table (no audit columns)
                    existing_records = pd.read_sql(f"SELECT {id_column} FROM {table_name}", connection)
                    existing_ids = set(existing_records[id_column].tolist()) if not existing_records.empty else set()
                    
                    # Filter out records that already exist
                    new_records = df[~df[id_column].isin(existing_ids)]
                    
                    if not new_records.empty:
                        # Insert only new records with proper Unicode handling
                        dtypes = get_table_dtypes(table_name)
                        new_records.to_sql(table_name, connection, if_exists='append', index=False, dtype=dtypes)
                        logging.info(f"Successfully inserted {len(new_records)} new {table_name} records")
                        print(f"✅ Inserted {len(new_records)} new {table_name} records")
                    else:
                        logging.info(f"No new {table_name} records to insert - all records already exist")
                        print(f"✅ All {len(df)} {table_name} records already exist - no changes needed")
                    
        elif table_name == 'employee':
            # For employee table, implement upsert logic with proper audit fields
            with engine.begin() as connection:
                # Check if any employees already exist
                existing_check = connection.execute(text("SELECT COUNT(*) as count FROM employee")).fetchone()
                
                if existing_check[0] > 0:
                    # Update existing records and insert new ones
                    print(f"🔄 Found existing employee records, performing upsert...")
                    
                    # Get existing employees with their CreateDate
                    existing_employees = pd.read_sql(
                        "SELECT employee_id, CreateDate FROM employee", 
                        connection
                    )
                    
                    # Update LastModifiedDate for all records, but preserve CreateDate for existing ones
                    now = pd.Timestamp.now()
                    df['LastModifiedDate'] = now
                    
                    # Merge with existing data to preserve CreateDate
                    df_with_create_dates = df.merge(
                        existing_employees[['employee_id', 'CreateDate']], 
                        on='employee_id', 
                        how='left',
                        suffixes=('', '_existing')
                    )
                    
                    # For new employees (no existing CreateDate), use current time
                    # For existing employees, use the preserved CreateDate
                    df_with_create_dates['CreateDate_final'] = df_with_create_dates['CreateDate_existing'].fillna(now)
                    
                    # Drop the temporary columns and update the main DataFrame
                    df_final = df.copy()
                    df_final['CreateDate'] = df_with_create_dates['CreateDate_final']
                    df_final['LastModifiedDate'] = now
                    
                    # Delete existing employees that match our current batch
                    employee_ids = "', '".join(df['employee_id'].tolist())
                    delete_sql = f"DELETE FROM employee WHERE employee_id IN ('{employee_ids}')"
                    connection.execute(text(delete_sql))
                    
                    # Insert all records with proper Unicode handling
                    dtypes = get_table_dtypes('employee')
                    df_final.to_sql('employee', connection, if_exists='append', index=False, dtype=dtypes)
                    logging.info(f"Successfully upserted {len(df_final)} employee records")
                    print(f"✅ Upserted {len(df_final)} employee records")
                else:
                    # First time load with proper Unicode handling
                    dtypes = get_table_dtypes('employee')
                    df.to_sql('employee', connection, if_exists='append', index=False, dtype=dtypes)
                    logging.info(f"Successfully loaded {len(df)} employee records (first time)")
                    print(f"✅ Loaded {len(df)} employee records (first time)")
        
        elif table_name == 'skill':
            # For skill table with dependencies, use upsert approach
            with engine.begin() as connection:
                # Check if table has data
                count_result = connection.execute(text(f"SELECT COUNT(*) as count FROM skill")).fetchone()
                
                if count_result[0] > 0:
                    print(f"🔄 Skill table has dependencies, performing upsert...")
                    
                    # Delete specific records that match our data
                    skill_ids = "', '".join(df['skill_id'].tolist())
                    delete_sql = f"DELETE FROM skill WHERE skill_id IN ('{skill_ids}')"
                    connection.execute(text(delete_sql))
                    
                    # Insert new records
                    df.to_sql('skill', connection, if_exists='append', index=False)
                    logging.info(f"Successfully upserted {len(df)} skill records")
                    print(f"✅ Upserted {len(df)} skill records")
                else:
                    # First time load
                    df.to_sql('skill', connection, if_exists='append', index=False)
                    logging.info(f"Successfully loaded {len(df)} skill records (first time)")
                    print(f"✅ Loaded {len(df)} skill records (first time)")
        
        else:
            # For other fact tables, use append
            df.to_sql(table_name, engine, if_exists='append', index=False)
            logging.info(f"Successfully loaded {len(df)} records to {table_name} table (appended)")
            print(f"✅ Loaded {len(df)} records to {table_name}")
        
    except Exception as e:
        logging.error(f"Error loading data to {table_name}: {str(e)}")
        print(f"❌ Error loading data to {table_name}: {str(e)}")
        raise
