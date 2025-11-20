"""
Reset NDS Tables Script
Truncates all NDS tables in the correct order to avoid foreign key constraint errors
"""
from sqlalchemy import create_engine, text
from config.db_config import NDS_DB
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')

def reset_nds_tables():
    """
    Reset all NDS tables by deleting all data (safer than truncate with complex FK relationships)
    """
    engine = create_engine(NDS_DB)
    
    # Define deletion order (most dependent tables first)
    deletion_order = [
        # Most dependent tables first (fact tables, junction tables)
        'timesheet',
        'training_result',
        'training_enrollment', 
        'employee_skill',
        'project_allocation',
        'staff_level_skill_requirements',
        
        # Dimension tables with dependencies
        'project',
        'training_course',
        
        # Main dimension tables (parent tables)
        'employee',
        'skill',
        'tech_group',
        'staff_level',
        'bu',
        'SkillLevelReference'
    ]
    
    try:
        with engine.begin() as connection:
            print("🔄 Starting NDS table reset process using DELETE...")
            
            # Temporarily disable foreign key constraints for faster deletion
            print("🔧 Temporarily disabling foreign key constraints...")
            try:
                connection.execute(text("EXEC sp_MSforeachtable 'ALTER TABLE ? NOCHECK CONSTRAINT all'"))
                print("✅ Foreign key constraints disabled")
            except Exception as e:
                print(f"⚠️ Warning: Could not disable FK constraints: {str(e)}")
            
            for table_name in deletion_order:
                try:
                    # Check if table exists
                    table_check = connection.execute(text(f"""
                        SELECT COUNT(*) as table_count 
                        FROM INFORMATION_SCHEMA.TABLES 
                        WHERE TABLE_NAME = '{table_name}' AND TABLE_SCHEMA = 'dbo'
                    """)).fetchone()
                    
                    if table_check[0] > 0:
                        # Delete all data from the table
                        result = connection.execute(text(f"DELETE FROM {table_name}"))
                        rows_affected = result.rowcount if hasattr(result, 'rowcount') else 'unknown'
                        logging.info(f"✅ Cleared {table_name} ({rows_affected} rows)")
                        print(f"✅ Cleared {table_name}")
                    else:
                        print(f"⚠️  Table {table_name} does not exist - skipping")
                        
                except Exception as e:
                    logging.error(f"❌ Error clearing {table_name}: {str(e)}")
                    print(f"❌ Error clearing {table_name}: {str(e)}")
                    # Continue with next table instead of stopping
                    continue
            
            # Re-enable foreign key constraints
            print("🔧 Re-enabling foreign key constraints...")
            try:
                connection.execute(text("EXEC sp_MSforeachtable 'ALTER TABLE ? WITH CHECK CHECK CONSTRAINT all'"))
                print("✅ Foreign key constraints re-enabled")
            except Exception as e:
                print(f"⚠️ Warning: Could not re-enable FK constraints: {str(e)}")
            
            # Reset identity columns
            print("🔄 Resetting identity columns...")
            try:
                # Get all tables with identity columns and reset them
                tables_with_identity = connection.execute(text("""
                    SELECT TABLE_NAME 
                    FROM INFORMATION_SCHEMA.TABLES t
                    WHERE EXISTS (
                        SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS c
                        WHERE c.TABLE_NAME = t.TABLE_NAME 
                        AND COLUMNPROPERTY(OBJECT_ID(c.TABLE_SCHEMA + '.' + c.TABLE_NAME), c.COLUMN_NAME, 'IsIdentity') = 1
                    )
                    AND TABLE_SCHEMA = 'dbo'
                """)).fetchall()
                
                for table in tables_with_identity:
                    try:
                        connection.execute(text(f"DBCC CHECKIDENT('{table[0]}', RESEED, 0)"))
                        print(f"✅ Reset identity for {table[0]}")
                    except Exception as e:
                        print(f"⚠️ Could not reset identity for {table[0]}: {str(e)}")
                        
            except Exception as e:
                print(f"⚠️ Warning: Could not reset identity columns: {str(e)}")
            
            print("\n🎉 NDS database reset completed!")
            print("All tables are now empty and ready for fresh ETL load.")
            
    except Exception as e:
        logging.error(f"❌ Critical error during reset: {str(e)}")
        print(f"❌ Critical error during reset: {str(e)}")
        raise

if __name__ == '__main__':
    reset_nds_tables()
